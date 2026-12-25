//! Operator CLI subcommands: `awanfs status` and `awanfs inspect-volume` (#660).

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::StatusCode;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use s3_server::scrub::ScrubReport;
use s3_server::volume::{inspect_data_dir_read_only, DataDirInspection};
use serde::Serialize;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_STATUS_URL: &str = "http://127.0.0.1:9000";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn print_status_help() {
    println!(
        "\
Usage: awanfs status [OPTIONS]

Print a one-screen health, metrics, volume, memory, and scrub summary of a running AwanFS server.

Options:
      --url <URL>   Base URL of the server or --admin-listen address (default: http://127.0.0.1:9000)
      --json        Print the summary as JSON
  -h, --help        Print this help message and exit

Exit codes:
  0  Server is reachable and ready
  1  Server is reachable but not ready
  2  Server is unreachable or arguments are invalid"
    );
}

pub(crate) fn print_inspect_volume_help() {
    println!(
        "\
Usage: awanfs inspect-volume <DATA_DIR>... [OPTIONS]
       awanfs inspect-volume --pool-dirs <DIR1,DIR2,...> [OPTIONS]

Inspect one or more stopped server data directories strictly read-only (never writes, creates, or truncates).
Refuses to run while a server holds <DATA_DIR>/.awanfs.lock on any inspected directory.

Options:
      --pool-dirs <DIRS>  Comma-separated JBOD pool drive directories to inspect together
      --json              Print the inspection report as JSON
  -h, --help              Print this help message and exit"
    );
}

#[derive(Debug, Serialize)]
struct StatusVolumes {
    count: u64,
    active_id: u64,
    used_bytes: u64,
    free_span_bytes: u64,
    objects_total: u64,
    live_bytes: u64,
    pending_reclaim_bytes: u64,
}

#[derive(Debug, Serialize)]
struct StatusMemory {
    budget_bytes: u64,
    cache_budget_bytes: u64,
    cache_used_bytes: u64,
    spill_budget_bytes: u64,
    bodies_budget_bytes: u64,
    bodies_in_use_bytes: u64,
    bodies_rejected_total: u64,
}

#[derive(Debug, Serialize)]
struct StatusErrors {
    corrupt_needles_total: u64,
    read_checksum_failures_total: u64,
}

#[derive(Debug, Serialize)]
struct StatusSummary {
    url: String,
    live: bool,
    ready: bool,
    reason: Option<String>,
    version: String,
    commit: String,
    format: u32,
    target: String,
    profile: String,
    uptime_seconds: f64,
    volumes: StatusVolumes,
    memory: StatusMemory,
    scrub: ScrubReport,
    errors: StatusErrors,
}

struct HttpAnswer {
    status: StatusCode,
    profile_header: Option<String>,
    body: Bytes,
}

async fn fetch_endpoint_https(base_url: &str, path: &str) -> Result<HttpAnswer, String> {
    let full = format!("{}{}", base_url, path);
    let uri: hyper::Uri = full
        .parse()
        .map_err(|e| format!("invalid URL {}: {}", full, e))?;
    let host = uri
        .host()
        .ok_or_else(|| format!("missing host in URL {}", full))?
        .to_string();
    let port = uri.port_u16().unwrap_or(443);
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_string())
        .unwrap_or_else(|| host.clone());
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");

    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        let _ = roots.add(cert);
    }
    #[cfg(feature = "pq-tls")]
    let provider = s3_server::tls_pq::ring_with_x25519mlkem768();
    #[cfg(not(feature = "pq-tls"))]
    let provider = rustls::crypto::ring::default_provider();
    let tls_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS config error: {}", e))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_cfg));
    let server_name = rustls_pki_types::ServerName::try_from(host.clone())
        .map_err(|e| format!("invalid TLS host {:?}: {}", host, e))?;

    let tcp = tokio::time::timeout(REQUEST_TIMEOUT, tokio::net::TcpStream::connect((host.as_str(), port)))
        .await
        .map_err(|_| format!("timed out connecting to {}", full))?
        .map_err(|e| format!("cannot connect to {}: {}", full, e))?;
    let tls = tokio::time::timeout(REQUEST_TIMEOUT, connector.connect(server_name, tcp))
        .await
        .map_err(|_| format!("TLS handshake timed out for {}", full))?
        .map_err(|e| format!("TLS handshake failed for {}: {}", full, e))?;

    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(|e| format!("HTTP handshake failed for {}: {}", full, e))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = hyper::Request::get(path_and_query)
        .header(hyper::header::HOST, authority)
        .body(Empty::<Bytes>::new())
        .map_err(|e| format!("failed to build request for {}: {}", full, e))?;
    let resp = tokio::time::timeout(REQUEST_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| format!("timed out waiting for response from {}", full))?
        .map_err(|e| format!("request failed for {}: {}", full, e))?;
    let status = resp.status();
    let profile_header = resp
        .headers()
        .get("x-awanfs-profile")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    const MAX_ADMIN_RESP_BYTES: usize = 16 * 1024 * 1024;
    let collected = tokio::time::timeout(
        REQUEST_TIMEOUT,
        http_body_util::Limited::new(resp.into_body(), MAX_ADMIN_RESP_BYTES).collect(),
    )
        .await
        .map_err(|_| format!("timed out reading response from {}", full))?
        .map_err(|e| format!("error reading response from {}: {}", full, e))?;
    Ok(HttpAnswer {
        status,
        profile_header,
        body: collected.to_bytes(),
    })
}

async fn fetch_endpoint(
    client: &Client<hyper_util::client::legacy::connect::HttpConnector, Empty<Bytes>>,
    base_url: &str,
    path: &str,
) -> Result<HttpAnswer, String> {
    if base_url.starts_with("https://") {
        return fetch_endpoint_https(base_url, path).await;
    }
    let full = format!("{}{}", base_url, path);
    let uri: hyper::Uri = full
        .parse()
        .map_err(|e| format!("invalid URL {}: {}", full, e))?;
    let req = hyper::Request::get(uri)
        .body(Empty::new())
        .map_err(|e| format!("failed to build request for {}: {}", full, e))?;
    let resp = tokio::time::timeout(REQUEST_TIMEOUT, client.request(req))
        .await
        .map_err(|_| format!("timed out connecting to {}", full))?
        .map_err(|e| format!("cannot connect to {}: {}", full, e))?;
    let status = resp.status();
    let profile_header = resp
        .headers()
        .get("x-awanfs-profile")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    const MAX_ADMIN_RESP_BYTES: usize = 16 * 1024 * 1024;
    let collected = tokio::time::timeout(
        REQUEST_TIMEOUT,
        http_body_util::Limited::new(resp.into_body(), MAX_ADMIN_RESP_BYTES).collect(),
    )
        .await
        .map_err(|_| format!("timed out reading response from {}", full))?
        .map_err(|e| format!("error reading response from {}: {}", full, e))?;
    Ok(HttpAnswer {
        status,
        profile_header,
        body: collected.to_bytes(),
    })
}

fn parse_labels(raw: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let mut rest = raw.trim();
    while !rest.is_empty() {
        let Some((k, after_eq)) = rest.split_once('=') else {
            break;
        };
        let key = k.trim().trim_start_matches(',').trim();
        let after_eq = after_eq.trim_start();
        if let Some(quoted) = after_eq.strip_prefix('"') {
            if let Some((val, tail)) = quoted.split_once('"') {
                out.insert(key.to_string(), val.to_string());
                rest = tail.trim_start_matches(',').trim();
                continue;
            }
        }
        break;
    }
    out
}

struct ParsedMetrics {
    gauges: HashMap<String, f64>,
    version: String,
    commit: String,
    format: u32,
    target: String,
    profile: Option<String>,
}

fn parse_prometheus_metrics(text: &str) -> ParsedMetrics {
    let mut parsed = ParsedMetrics {
        gauges: HashMap::new(),
        version: "unknown".to_string(),
        commit: "unknown".to_string(),
        format: 0,
        target: "unknown".to_string(),
        profile: None,
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((series, val_str)) = line.rsplit_once(' ') else {
            continue;
        };
        let Ok(val) = val_str.trim().parse::<f64>() else {
            continue;
        };
        if let Some((name, rest)) = series.split_once('{') {
            let labels_str = rest.strip_suffix('}').unwrap_or(rest);
            let labels = parse_labels(labels_str);
            if name == "awanfs_build_info" {
                if let Some(v) = labels.get("version") {
                    parsed.version = v.clone();
                }
                if let Some(c) = labels.get("commit") {
                    parsed.commit = c.clone();
                }
                if let Some(f) = labels.get("format").and_then(|s| s.parse::<u32>().ok()) {
                    parsed.format = f;
                }
                if let Some(t) = labels.get("target") {
                    parsed.target = t.clone();
                }
            } else if name == "awanfs_profile" {
                if let Some(p) = labels.get("profile") {
                    parsed.profile = Some(p.clone());
                }
            }
        } else {
            parsed.gauges.insert(series.to_string(), val);
        }
    }
    parsed
}

fn gauge_u64(m: &ParsedMetrics, name: &str) -> u64 {
    m.gauges
        .get(name)
        .copied()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| v.round() as u64)
        .unwrap_or(0)
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB ({} B)", b / GIB, bytes)
    } else if b >= MIB {
        format!("{:.2} MiB ({} B)", b / MIB, bytes)
    } else if b >= KIB {
        format!("{:.1} KiB ({} B)", b / KIB, bytes)
    } else {
        format!("{} B", bytes)
    }
}

fn format_uptime(secs: f64) -> String {
    if !secs.is_finite() || secs < 0.0 {
        return "unknown".to_string();
    }
    let total = secs.floor() as u64;
    let days = total / 86_400;
    let hours = (total % 86_400) / 3600;
    let mins = (total % 3600) / 60;
    let rem_s = secs - ((days * 86_400 + hours * 3600 + mins * 60) as f64);
    if days > 0 {
        format!("{}d {}h {}m {:.0}s", days, hours, mins, rem_s)
    } else if hours > 0 {
        format!("{}h {}m {:.0}s", hours, mins, rem_s)
    } else if mins > 0 {
        format!("{}m {:.1}s", mins, rem_s)
    } else {
        format!("{:.1}s", secs)
    }
}

fn print_status_human(s: &StatusSummary) {
    let state_line = if s.ready {
        format!("ready (live={})", s.live)
    } else {
        let why = s.reason.as_deref().unwrap_or("unknown");
        format!("not ready: {} (live={})", why, s.live)
    };
    println!("AwanFS Status ({})", s.url);
    println!("  State:   {}", state_line);
    println!(
        "  Version: {} ({}, format {}, {}, profile {})",
        s.version, s.commit, s.format, s.target, s.profile
    );
    println!("  Uptime:  {}", format_uptime(s.uptime_seconds));
    println!(
        "  Volumes: {} open (active #{}), {} used, {} free span",
        s.volumes.count,
        s.volumes.active_id,
        format_bytes(s.volumes.used_bytes),
        format_bytes(s.volumes.free_span_bytes)
    );
    println!(
        "  Objects: {} live ({}), {} pending reclaim",
        s.volumes.objects_total,
        format_bytes(s.volumes.live_bytes),
        format_bytes(s.volumes.pending_reclaim_bytes)
    );
    println!(
        "  Memory:  budget {} | cache {} / {} | spill {} | bodies {} / {} (rejected {})",
        format_bytes(s.memory.budget_bytes),
        format_bytes(s.memory.cache_used_bytes),
        format_bytes(s.memory.cache_budget_bytes),
        format_bytes(s.memory.spill_budget_bytes),
        format_bytes(s.memory.bodies_in_use_bytes),
        format_bytes(s.memory.bodies_budget_bytes),
        s.memory.bodies_rejected_total
    );
    println!(
        "  Scrub:   pass {}, checked {} (good {}, bad {}), duration {:.3}s | corrupt_needles={}, checksum_failures={}",
        s.scrub.pass,
        s.scrub.checked,
        s.scrub.good,
        s.scrub.bad,
        s.scrub.duration_seconds,
        s.errors.corrupt_needles_total,
        s.errors.read_checksum_failures_total
    );
    for bad in &s.scrub.bad_needles {
        println!(
            "    bad needle: volume={} offset={} key={:?} error={}",
            bad.volume_id, bad.offset, bad.key, bad.error
        );
    }
}

pub(crate) fn run_status(args: &[String]) -> i32 {
    let mut url = DEFAULT_STATUS_URL.to_string();
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => {
                print_status_help();
                return 0;
            }
            "--json" => {
                json = true;
                i += 1;
            }
            "--url" => {
                let Some(v) = args.get(i + 1) else {
                    eprintln!("--url requires a value");
                    return 2;
                };
                url = v.trim_end_matches('/').to_string();
                i += 2;
            }
            other => {
                eprintln!("unknown option for status: {}", other);
                return 2;
            }
        }
    }

    let parsed_uri: hyper::Uri = match url.parse() {
        Ok(u) => u,
        Err(e) => {
            eprintln!("invalid --url {:?}: {}", url, e);
            return 2;
        }
    };
    if !matches!(parsed_uri.scheme_str(), Some("http") | Some("https")) {
        eprintln!(
            "unsupported URL scheme in {:?}: status requires an http:// or https:// URL",
            url
        );
        return 2;
    }

    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("failed to initialize async runtime: {}", e);
            return 2;
        }
    };

    let res = rt.block_on(async {
        let client = Client::builder(TokioExecutor::new()).build_http::<Empty<Bytes>>();
        let ready_res = fetch_endpoint(&client, &url, "/_awanfs/health/ready").await;
        let live_res = fetch_endpoint(&client, &url, "/_awanfs/health/live").await;
        let ready_ans = match (ready_res, live_res) {
            (Err(e_ready), Err(_)) => return Err(e_ready),
            (Err(e_ready), Ok(_)) => return Err(e_ready),
            (Ok(r), l) => (r, l.ok()),
        };

        let metrics_ans = fetch_endpoint(&client, &url, "/_awanfs/metrics").await.ok();
        let scrub_ans = fetch_endpoint(&client, &url, "/_awanfs/scrub").await.ok();

        let (ready_http, live_http) = ready_ans;
        let live = live_http
            .as_ref()
            .is_some_and(|a| a.status == StatusCode::OK);
        let ready = ready_http.status == StatusCode::OK;
        let reason = if ready {
            None
        } else {
            let txt = String::from_utf8_lossy(&ready_http.body).trim().to_string();
            let stripped = txt.strip_prefix("not ready: ").unwrap_or(&txt).trim().to_string();
            Some(if stripped.is_empty() {
                format!("HTTP {}", ready_http.status.as_u16())
            } else {
                stripped
            })
        };

        let metrics_text = metrics_ans
            .as_ref()
            .filter(|a| a.status == StatusCode::OK)
            .map(|a| String::from_utf8_lossy(&a.body).to_string())
            .unwrap_or_default();
        let pm = parse_prometheus_metrics(&metrics_text);

        let scrub = scrub_ans
            .as_ref()
            .filter(|a| a.status == StatusCode::OK)
            .and_then(|a| serde_json::from_slice::<ScrubReport>(&a.body).ok())
            .unwrap_or_default();

        let profile = pm
            .profile
            .clone()
            .or_else(|| ready_http.profile_header.clone())
            .or_else(|| live_http.and_then(|a| a.profile_header))
            .unwrap_or_else(|| "unknown".to_string());

        let uptime_seconds = pm
            .gauges
            .get("awanfs_uptime_seconds")
            .copied()
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);

        Ok(StatusSummary {
            url: url.clone(),
            live,
            ready,
            reason,
            version: pm.version.clone(),
            commit: pm.commit.clone(),
            format: pm.format,
            target: pm.target.clone(),
            profile,
            uptime_seconds,
            volumes: StatusVolumes {
                count: gauge_u64(&pm, "awanfs_volumes_open"),
                active_id: gauge_u64(&pm, "awanfs_active_volume_id"),
                used_bytes: gauge_u64(&pm, "awanfs_volume_used_bytes"),
                free_span_bytes: gauge_u64(&pm, "awanfs_volume_free_span_bytes"),
                objects_total: gauge_u64(&pm, "awanfs_objects_total"),
                live_bytes: gauge_u64(&pm, "awanfs_bytes_total"),
                pending_reclaim_bytes: gauge_u64(&pm, "awanfs_bytes_pending_reclaim"),
            },
            memory: StatusMemory {
                budget_bytes: gauge_u64(&pm, "awanfs_memory_budget_bytes"),
                cache_budget_bytes: gauge_u64(&pm, "awanfs_memory_budget_cache_bytes"),
                cache_used_bytes: gauge_u64(&pm, "awanfs_payload_cache_bytes"),
                spill_budget_bytes: gauge_u64(&pm, "awanfs_memory_budget_spill_bytes"),
                bodies_budget_bytes: gauge_u64(&pm, "awanfs_memory_budget_bodies_bytes"),
                bodies_in_use_bytes: gauge_u64(&pm, "awanfs_memory_bodies_in_use_bytes"),
                bodies_rejected_total: gauge_u64(&pm, "awanfs_memory_bodies_rejected_total"),
            },
            scrub,
            errors: StatusErrors {
                corrupt_needles_total: gauge_u64(&pm, "awanfs_corrupt_needles_total"),
                read_checksum_failures_total: gauge_u64(&pm, "awanfs_read_checksum_failures_total"),
            },
        })
    });

    match res {
        Err(e) => {
            eprintln!("status unreachable: {}", e);
            2
        }
        Ok(summary) => {
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&summary).unwrap_or_else(|_| "{}".to_string())
                );
            } else {
                print_status_human(&summary);
            }
            if summary.ready {
                0
            } else {
                1
            }
        }
    }
}

fn print_inspect_human(report: &DataDirInspection) {
    println!("Data directory: {}", report.data_dir);
    if report.volumes.is_empty() {
        println!("  (no volume_NNNN.dat files found)");
        return;
    }
    for v in &report.volumes {
        println!(
            "  volume_{:04}.dat: format={} size={} used={} needles={} (live={}, dead={}) live_bytes={} (payload={}) dead_bytes={} gaps={}",
            v.volume_id,
            v.format_version,
            format_bytes(v.size_bytes),
            format_bytes(v.used_bytes),
            v.needle_count,
            v.live_needles,
            v.dead_needles,
            format_bytes(v.live_bytes),
            format_bytes(v.live_payload_bytes),
            format_bytes(v.dead_bytes),
            v.gaps
        );
        println!(
            "    journal volume_{:04}.idx: state={} exists={} size={} records={} torn_bytes={} unjournaled_needles={}",
            v.volume_id,
            v.journal_state,
            v.journal_exists,
            format_bytes(v.journal_size_bytes),
            v.journal_records,
            v.journal_torn_bytes,
            v.journal_unjournaled_needles
        );
    }
    println!(
        "  Totals: volumes={} size={} used={} needles={} (live={}, dead={}) live_bytes={} (payload={}) dead_bytes={}",
        report.totals.volume_count,
        format_bytes(report.totals.size_bytes),
        format_bytes(report.totals.used_bytes),
        report.totals.needle_count,
        report.totals.live_needles,
        report.totals.dead_needles,
        format_bytes(report.totals.live_bytes),
        format_bytes(report.totals.live_payload_bytes),
        format_bytes(report.totals.dead_bytes)
    );
}

#[derive(Debug, Serialize)]
struct PoolDriveInspection {
    drive_index: usize,
    ec_shards: u64,
    ec_manifests: u64,
    #[serde(flatten)]
    report: DataDirInspection,
}

#[derive(Debug, Serialize)]
struct PoolInspection {
    drives: Vec<PoolDriveInspection>,
    ec_shards_total: u64,
    ec_manifests_total: u64,
    totals: s3_server::volume::InspectionTotals,
}

fn count_ext_read_only(dir: &Path, ext: &str) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some(ext))
        .count() as u64
}

fn print_pool_inspect_human(pool_report: &PoolInspection) {
    for d in &pool_report.drives {
        println!(
            "=== Drive {} (ec_shards={}, ec_manifests={}) ===",
            d.drive_index, d.ec_shards, d.ec_manifests
        );
        print_inspect_human(&d.report);
    }
    println!(
        "Pool summary: drives={} volumes={} size={} used={} needles={} (live={}, dead={}) live_bytes={} (payload={}) dead_bytes={} ec_shards={} ec_manifests={}",
        pool_report.drives.len(),
        pool_report.totals.volume_count,
        format_bytes(pool_report.totals.size_bytes),
        format_bytes(pool_report.totals.used_bytes),
        pool_report.totals.needle_count,
        pool_report.totals.live_needles,
        pool_report.totals.dead_needles,
        format_bytes(pool_report.totals.live_bytes),
        format_bytes(pool_report.totals.live_payload_bytes),
        format_bytes(pool_report.totals.dead_bytes),
        pool_report.ec_shards_total,
        pool_report.ec_manifests_total,
    );
}

pub(crate) fn run_inspect_volume(args: &[String]) -> i32 {
    let mut dirs: Vec<String> = Vec::new();
    let mut force_pool_format = false;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "-h" | "--help" => {
                print_inspect_volume_help();
                return 0;
            }
            "--json" => {
                json = true;
                i += 1;
            }
            "--pool-dirs" => {
                let Some(val) = args.get(i + 1) else {
                    eprintln!("--pool-dirs requires a comma-separated list of directories");
                    return 2;
                };
                force_pool_format = true;
                for part in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    dirs.push(part.to_string());
                }
                i += 2;
            }
            other if other.starts_with("--pool-dirs=") => {
                force_pool_format = true;
                let val = &other["--pool-dirs=".len()..];
                for part in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    dirs.push(part.to_string());
                }
                i += 1;
            }
            other if other.starts_with('-') => {
                eprintln!("unknown option for inspect-volume: {}", other);
                return 2;
            }
            pos => {
                dirs.push(pos.to_string());
                i += 1;
            }
        }
    }

    if dirs.is_empty() {
        eprintln!("inspect-volume requires <DATA_DIR> (or --pool-dirs <DIR1,DIR2,...>)");
        return 2;
    }

    if dirs.len() == 1 && !force_pool_format {
        match inspect_data_dir_read_only(Path::new(&dirs[0])) {
            Ok(report) => {
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&report).unwrap_or_else(|_| "{}".to_string())
                    );
                } else {
                    print_inspect_human(&report);
                }
                return 0;
            }
            Err(e) => {
                eprintln!("inspect-volume failed: {}", e);
                return 1;
            }
        }
    }

    let mut drives = Vec::with_capacity(dirs.len());
    let mut ec_shards_total = 0u64;
    let mut ec_manifests_total = 0u64;
    let mut totals = s3_server::volume::InspectionTotals::default();
    for (idx, dir) in dirs.iter().enumerate() {
        let p = Path::new(dir);
        match inspect_data_dir_read_only(p) {
            Ok(report) => {
                let ec_shards = count_ext_read_only(&p.join("ec"), "ec");
                let ec_manifests = count_ext_read_only(&p.join("ec").join("manifests"), "json");
                ec_shards_total += ec_shards;
                ec_manifests_total += ec_manifests;
                totals.volume_count += report.totals.volume_count;
                totals.size_bytes += report.totals.size_bytes;
                totals.used_bytes += report.totals.used_bytes;
                totals.needle_count += report.totals.needle_count;
                totals.live_needles += report.totals.live_needles;
                totals.dead_needles += report.totals.dead_needles;
                totals.live_bytes += report.totals.live_bytes;
                totals.live_payload_bytes += report.totals.live_payload_bytes;
                totals.dead_bytes += report.totals.dead_bytes;
                drives.push(PoolDriveInspection {
                    drive_index: idx,
                    ec_shards,
                    ec_manifests,
                    report,
                });
            }
            Err(e) => {
                eprintln!("inspect-volume failed on drive {} ({}): {}", idx, dir, e);
                return 1;
            }
        }
    }

    let pool_report = PoolInspection {
        drives,
        ec_shards_total,
        ec_manifests_total,
        totals,
    };
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&pool_report).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        print_pool_inspect_human(&pool_report);
    }
    0
}

fn print_notary_keygen_help() {
    println!(
        "Usage: awanfs notary-keygen --out-private <PATH> --out-public <PATH> [--force]\n\n\
Generates a hybrid Ed25519 + NIST FIPS 204 ML-DSA-65 WORM Object-Lock notary keypair (#900).\n\n\
Options:\n  \
--out-private <PATH>  Output path for private key JSON (written atomically with mode 0600 on Unix)\n  \
--out-public <PATH>   Output path for public key JSON (mode 0644)\n  \
--force               Overwrite existing output files\n  \
--help, -h            Print this help message"
    );
}

/// `awanfs notary-keygen --out-private <PATH> --out-public <PATH> [--force]` (#900).
pub fn run_notary_keygen(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_notary_keygen_help();
        return 0;
    }
    #[cfg(not(feature = "worm-notary"))]
    {
        let _ = args;
        eprintln!(
            "error: notary-keygen requires building awanfs with --features worm-notary"
        );
        2
    }
    #[cfg(feature = "worm-notary")]
    {
        let mut out_private: Option<std::path::PathBuf> = None;
        let mut out_public: Option<std::path::PathBuf> = None;
        let mut force = false;
        let mut i = 0usize;
        while i < args.len() {
            match args[i].as_str() {
                "--out-private" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        eprintln!("error: --out-private requires a path");
                        return 2;
                    };
                    out_private = Some(std::path::PathBuf::from(v));
                }
                "--out-public" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        eprintln!("error: --out-public requires a path");
                        return 2;
                    };
                    out_public = Some(std::path::PathBuf::from(v));
                }
                "--force" => force = true,
                other => {
                    eprintln!("error: unknown argument {:?} for notary-keygen", other);
                    return 2;
                }
            }
            i += 1;
        }
        let (Some(priv_p), Some(pub_p)) = (out_private, out_public) else {
            eprintln!("error: notary-keygen requires both --out-private <PATH> and --out-public <PATH>");
            return 2;
        };
        match s3_server::notary::generate_keypair_files(&priv_p, &pub_p, force) {
            Ok(key_id) => {
                println!(
                    "generated hybrid ed25519+ml-dsa-65 notary keypair key_id={} private={} public={}",
                    key_id,
                    priv_p.display(),
                    pub_p.display()
                );
                0
            }
            Err(e) => {
                eprintln!("error: notary-keygen failed: {}", e);
                2
            }
        }
    }
}

fn print_verify_receipt_help() {
    println!(
        "Usage: awanfs verify-receipt --receipt <FILE> --pubkey <FILE> [options]\n\n\
Offline verifier for detached hybrid Ed25519 + ML-DSA-65 WORM notary receipts (#900).\n\n\
Options:\n  \
--receipt <FILE>            Path to detached .receipt.json file (required)\n  \
--pubkey <FILE>             Path to notary-pubkey.json or /_awanfs/notary/pubkey JSON (required)\n  \
--object <FILE>             Optional local object file to stream-hash and check against payload_sha256\n  \
--bucket <NAME>             Assert receipt object.bucket matches <NAME>\n  \
--key <KEY>                 Assert receipt object.key matches <KEY>\n  \
--version-id <VID>          Assert receipt object.version_id matches <VID>\n  \
--min-retain-until ISO8601  Assert receipt retention is at least ISO8601 (RFC 3339 UTC)\n  \
--volume-id <N>             Assert receipt volume_id matches <N>\n  \
--json                      Emit deterministic JSON result to stdout\n  \
--help, -h                  Print this help message"
    );
}

#[derive(Serialize)]
struct CliErrorOutcome {
    ok: bool,
    reason_code: &'static str,
    detail: String,
    receipt_id: Option<String>,
    key_id: Option<String>,
}

fn emit_cli_err(json: bool, reason_code: &'static str, detail: impl Into<String>) -> i32 {
    let detail = detail.into();
    if json {
        let out = CliErrorOutcome {
            ok: false,
            reason_code,
            detail,
            receipt_id: None,
            key_id: None,
        };
        println!("{}", serde_json::to_string(&out).unwrap_or_else(|_| "{}".to_string()));
    } else {
        eprintln!("{}: {}", reason_code, detail);
    }
    2
}

/// `awanfs verify-receipt --receipt <FILE> --pubkey <FILE> [assertions...] [--json]` (#900).
pub fn run_verify_receipt(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_verify_receipt_help();
        return 0;
    }
    let json = args.iter().any(|a| a == "--json");
    #[cfg(not(feature = "worm-notary"))]
    {
        emit_cli_err(
            json,
            "ERR_FEATURE_DISABLED",
            "verify-receipt requires building awanfs with --features worm-notary",
        )
    }
    #[cfg(feature = "worm-notary")]
    {
        let mut receipt_path: Option<std::path::PathBuf> = None;
        let mut pubkey_path: Option<std::path::PathBuf> = None;
        let mut object_path: Option<std::path::PathBuf> = None;
        let mut bucket: Option<String> = None;
        let mut key: Option<String> = None;
        let mut version_id: Option<String> = None;
        let mut min_retention_floor_ns: Option<u64> = None;
        let mut volume_id: Option<u32> = None;

        let mut i = 0usize;
        while i < args.len() {
            match args[i].as_str() {
                "--json" => {}
                "--receipt" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--receipt requires a file path");
                    };
                    receipt_path = Some(std::path::PathBuf::from(v));
                }
                "--pubkey" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--pubkey requires a file path");
                    };
                    pubkey_path = Some(std::path::PathBuf::from(v));
                }
                "--object" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--object requires a file path");
                    };
                    object_path = Some(std::path::PathBuf::from(v));
                }
                "--bucket" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--bucket requires a bucket name");
                    };
                    bucket = Some(v.clone());
                }
                "--key" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--key requires an object key");
                    };
                    key = Some(v.clone());
                }
                "--version-id" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--version-id requires a version id");
                    };
                    version_id = Some(v.clone());
                }
                "--min-retain-until" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(
                            json,
                            "ERR_CLI_ARGS",
                            "--min-retain-until requires an ISO 8601 UTC timestamp",
                        );
                    };
                    let Some((epoch_sec, _)) = s3_server::object_lock::parse_iso8601_z(v) else {
                        return emit_cli_err(
                            json,
                            "ERR_CLI_ARGS",
                            format!("invalid --min-retain-until ISO 8601 timestamp {:?}", v),
                        );
                    };
                    let Some(ns) = epoch_sec.checked_mul(1_000_000_000) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--min-retain-until timestamp overflow");
                    };
                    min_retention_floor_ns = Some(ns);
                }
                "--volume-id" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        return emit_cli_err(json, "ERR_CLI_ARGS", "--volume-id requires an integer");
                    };
                    match v.parse::<u32>() {
                        Ok(n) => volume_id = Some(n),
                        Err(_) => {
                            return emit_cli_err(
                                json,
                                "ERR_CLI_ARGS",
                                format!("--volume-id must be a non-negative u32, not {:?}", v),
                            );
                        }
                    }
                }
                other => {
                    return emit_cli_err(
                        json,
                        "ERR_CLI_ARGS",
                        format!("unknown argument {:?} for verify-receipt", other),
                    );
                }
            }
            i += 1;
        }

        let (Some(rec_p), Some(pub_p)) = (receipt_path, pubkey_path) else {
            return emit_cli_err(
                json,
                "ERR_CLI_ARGS",
                "verify-receipt requires both --receipt <FILE> and --pubkey <FILE>",
            );
        };

        let opts = s3_server::notary::VerifyOptions {
            object_path: object_path.as_deref(),
            bucket: bucket.as_deref(),
            key: key.as_deref(),
            version_id: version_id.as_deref(),
            min_retention_floor_ns,
            volume_id,
        };
        let outcome = s3_server::notary::verify_receipt_files(&rec_p, &pub_p, &opts);
        if json {
            println!(
                "{}",
                serde_json::to_string(&outcome).unwrap_or_else(|_| "{}".to_string())
            );
        } else if outcome.ok {
            println!(
                "OK: {} (receipt_id={}, key_id={})",
                outcome.detail,
                outcome.receipt_id.as_deref().unwrap_or(""),
                outcome.key_id.as_deref().unwrap_or("")
            );
        } else {
            eprintln!("{}: {}", outcome.reason_code, outcome.detail);
        }
        outcome.exit_code()
    }
}

