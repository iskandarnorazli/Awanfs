//! Request metrics for `/_awanfs/metrics` in Prometheus text format (#42).

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use parking_lot::RwLock;

/// S3 operations, as the metrics label them.
pub const OPERATIONS: &[&str] = &[
    "ListBuckets",
    "CreateBucket",
    "DeleteBucket",
    "HeadBucket",
    "ListObjects",
    "PutBucketLifecycle",
    "GetBucketLifecycle",
    "DeleteObjects",
    "PutObject",
    "CopyObject",
    "GetObject",
    "HeadObject",
    "DeleteObject",
    "CreateMultipartUpload",
    "UploadPart",
    "CompleteMultipartUpload",
    "AbortMultipartUpload",
    "Other",
];

/// Upper bounds of the latency histogram buckets, in seconds.
pub const LATENCY_BUCKETS: &[f64] = &[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

const CLASSES: [&str; 4] = ["2xx", "3xx", "4xx", "5xx"];

#[derive(Default)]
struct OpStats {
    /// By status class 2xx, 3xx, 4xx, 5xx.
    by_class: [AtomicU64; 4],
    /// Cumulative counts per `LATENCY_BUCKETS` bound; the last slot is +Inf.
    buckets: [AtomicU64; 13],
    /// Sum of durations in microseconds.
    sum_us: AtomicU64,
}

#[derive(Default)]
struct TaskStats {
    ticks: AtomicU64,
    buckets: [AtomicU64; 13],
    sum_us: AtomicU64,
}

/// Key-exchange group label names reported by `awanfs_tls_handshakes_total` (#900).
pub const TLS_KX_GROUPS: &[&str] = &[
    "X25519MLKEM768",
    "X25519",
    "secp256r1",
    "secp384r1",
    "none",
    "other",
];

/// Prometheus counters and gauges for one external async sink (`#870`, `#901`).
#[derive(Default)]
pub struct SinkMetrics {
    delivered: AtomicU64,
    dropped: AtomicU64,
    errors: AtomicU64,
    queue_lag: AtomicU64,
    queue_lag_high_water: AtomicU64,
}

impl SinkMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_enqueued(&self) {
        let cur = self.queue_lag.fetch_add(1, Ordering::AcqRel) + 1;
        let mut prev = self.queue_lag_high_water.load(Ordering::Relaxed);
        while cur > prev {
            match self.queue_lag_high_water.compare_exchange_weak(
                prev,
                cur,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    pub fn record_dequeued(&self) {
        let mut cur = self.queue_lag.load(Ordering::Acquire);
        while cur > 0 {
            match self.queue_lag.compare_exchange_weak(
                cur,
                cur - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    pub fn record_delivered(&self) {
        self.delivered.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_dropped(&self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Relaxed)
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    pub fn queue_lag(&self) -> u64 {
        self.queue_lag.load(Ordering::Relaxed)
    }

    pub fn queue_lag_high_water(&self) -> u64 {
        self.queue_lag_high_water.load(Ordering::Relaxed)
    }
}

pub struct Metrics {
    ops: Vec<OpStats>,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    tasks: RwLock<BTreeMap<String, Arc<TaskStats>>>,
    sinks: RwLock<BTreeMap<String, Arc<SinkMetrics>>>,
    durability_writes: [AtomicU64; 3],
    erasure_degraded_reads: AtomicU64,
    erasure_reconstructions: AtomicU64,
    tls_handshakes: [AtomicU64; 6],
    tls_pq_rejected_total: AtomicU64,
    notary_unattested_compliance_total: AtomicU64,
    notary_pending_volume_roots: AtomicU64,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            ops: OPERATIONS.iter().map(|_| OpStats::default()).collect(),
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            tasks: RwLock::new(BTreeMap::new()),
            sinks: RwLock::new(BTreeMap::new()),
            durability_writes: std::array::from_fn(|_| AtomicU64::new(0)),
            erasure_degraded_reads: AtomicU64::new(0),
            erasure_reconstructions: AtomicU64::new(0),
            tls_handshakes: std::array::from_fn(|_| AtomicU64::new(0)),
            tls_pq_rejected_total: AtomicU64::new(0),
            notary_unattested_compliance_total: AtomicU64::new(0),
            notary_pending_volume_roots: AtomicU64::new(0),
        }
    }
}

pub fn op_index(name: &str) -> usize {
    OPERATIONS.iter().position(|o| *o == name).unwrap_or(OPERATIONS.len() - 1)
}

impl Metrics {
    pub fn record(&self, op: &str, status: u16, seconds: f64, bytes_in: u64, bytes_out: u64) {
        let s = &self.ops[op_index(op)];
        let class = match status {
            200..=299 => 0,
            300..=399 => 1,
            400..=499 => 2,
            _ => 3,
        };
        s.by_class[class].fetch_add(1, Ordering::Relaxed);
        let slot = LATENCY_BUCKETS.iter().position(|&b| seconds <= b).unwrap_or(LATENCY_BUCKETS.len());
        s.buckets[slot].fetch_add(1, Ordering::Relaxed);
        s.sum_us.fetch_add((seconds * 1e6) as u64, Ordering::Relaxed);
        self.bytes_in.fetch_add(bytes_in, Ordering::Relaxed);
        self.bytes_out.fetch_add(bytes_out, Ordering::Relaxed);
    }

    pub fn record_background_tick(&self, task: &str, seconds: f64) {
        let stats = {
            let guard = self.tasks.read();
            guard.get(task).cloned()
        }
        .unwrap_or_else(|| {
            let mut guard = self.tasks.write();
            guard.entry(task.to_string()).or_insert_with(|| Arc::new(TaskStats::default())).clone()
        });
        stats.ticks.fetch_add(1, Ordering::Relaxed);
        let slot = LATENCY_BUCKETS.iter().position(|&b| seconds <= b).unwrap_or(LATENCY_BUCKETS.len());
        stats.buckets[slot].fetch_add(1, Ordering::Relaxed);
        stats.sum_us.fetch_add((seconds * 1e6) as u64, Ordering::Relaxed);
    }

    pub fn record_durability_write(&self, mode: crate::volume::Durability) {
        self.durability_writes[mode.code() as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_erasure_degraded_read(&self) {
        self.erasure_degraded_reads.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_erasure_reconstruction(&self) {
        self.erasure_reconstructions.fetch_add(1, Ordering::Relaxed);
    }

    pub fn erasure_degraded_reads(&self) -> u64 {
        self.erasure_degraded_reads.load(Ordering::Relaxed)
    }

    pub fn erasure_reconstructions(&self) -> u64 {
        self.erasure_reconstructions.load(Ordering::Relaxed)
    }

    pub fn record_tls_handshake(&self, kx_group: &str) {
        let idx = TLS_KX_GROUPS
            .iter()
            .position(|g| *g == kx_group)
            .unwrap_or(TLS_KX_GROUPS.len() - 1);
        self.tls_handshakes[idx].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_tls_pq_rejected(&self) {
        self.tls_pq_rejected_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn tls_pq_rejected_total(&self) -> u64 {
        self.tls_pq_rejected_total.load(Ordering::Relaxed)
    }

    pub fn record_notary_unattested_compliance(&self) {
        self.notary_unattested_compliance_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn notary_unattested_compliance_total(&self) -> u64 {
        self.notary_unattested_compliance_total
            .load(Ordering::Relaxed)
    }

    pub fn set_notary_pending_volume_roots(&self, count: u64) {
        self.notary_pending_volume_roots
            .store(count, Ordering::Relaxed);
    }

    pub fn notary_pending_volume_roots(&self) -> u64 {
        self.notary_pending_volume_roots.load(Ordering::Relaxed)
    }

    /// Registers (or retrieves) a named external sink's Prometheus metrics (`#870`, `#901`).
    pub fn register_sink(&self, name: impl Into<String>) -> Arc<SinkMetrics> {
        let name = name.into();
        let mut guard = self.sinks.write();
        guard
            .entry(name)
            .or_insert_with(|| Arc::new(SinkMetrics::new()))
            .clone()
    }
}

impl crate::pool::ErasureMetrics for Metrics {
    fn record_erasure_reconstruction(&self) {
        self.record_erasure_reconstruction();
    }

    fn record_erasure_degraded_read(&self) {
        self.record_erasure_degraded_read();
    }
}

impl Metrics {

    /// Requests of `op` answered so far, all status classes.
    pub fn requests(&self, op: &str) -> u64 {
        self.ops[op_index(op)].by_class.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }

    /// The request metrics in Prometheus text format.
    pub fn render(&self, out: &mut String) {
        out.push_str("# HELP awanfs_requests_total S3 requests answered, by operation and status class.\n# TYPE awanfs_requests_total counter\n");
        for (i, op) in OPERATIONS.iter().enumerate() {
            for (c, class) in CLASSES.iter().enumerate() {
                let n = self.ops[i].by_class[c].load(Ordering::Relaxed);
                if n > 0 {
                    let _ = writeln!(out, "awanfs_requests_total{{operation=\"{}\",status=\"{}\"}} {}", op, class, n);
                }
            }
        }
        out.push_str("# HELP awanfs_request_duration_seconds Time from request to response headers.\n# TYPE awanfs_request_duration_seconds histogram\n");
        for (i, op) in OPERATIONS.iter().enumerate() {
            let s = &self.ops[i];
            let total: u64 = s.buckets.iter().map(|b| b.load(Ordering::Relaxed)).sum();
            if total == 0 {
                continue;
            }
            let mut cum = 0;
            for (b, bound) in LATENCY_BUCKETS.iter().enumerate() {
                cum += s.buckets[b].load(Ordering::Relaxed);
                let _ = writeln!(out, "awanfs_request_duration_seconds_bucket{{operation=\"{}\",le=\"{}\"}} {}", op, bound, cum);
            }
            let _ = writeln!(out, "awanfs_request_duration_seconds_bucket{{operation=\"{}\",le=\"+Inf\"}} {}", op, total);
            let _ = writeln!(out, "awanfs_request_duration_seconds_sum{{operation=\"{}\"}} {}", op, s.sum_us.load(Ordering::Relaxed) as f64 / 1e6);
            let _ = writeln!(out, "awanfs_request_duration_seconds_count{{operation=\"{}\"}} {}", op, total);
        }
        let _ = writeln!(out, "# HELP awanfs_request_bytes_total Request body bytes declared by Content-Length.\n# TYPE awanfs_request_bytes_total counter\nawanfs_request_bytes_total {}", self.bytes_in.load(Ordering::Relaxed));
        let _ = writeln!(out, "# HELP awanfs_response_bytes_total Response body bytes declared by Content-Length.\n# TYPE awanfs_response_bytes_total counter\nawanfs_response_bytes_total {}", self.bytes_out.load(Ordering::Relaxed));
        out.push_str("# HELP awanfs_background_ticks_total Completed background scheduler ticks, by task.\n# TYPE awanfs_background_ticks_total counter\n");
        let tasks = self.tasks.read();
        for (name, s) in tasks.iter() {
            let n = s.ticks.load(Ordering::Relaxed);
            if n > 0 {
                let _ = writeln!(out, "awanfs_background_ticks_total{{task=\"{}\"}} {}", name, n);
            }
        }
        out.push_str("# HELP awanfs_background_tick_seconds Duration of background scheduler ticks.\n# TYPE awanfs_background_tick_seconds histogram\n");
        for (name, s) in tasks.iter() {
            let total: u64 = s.buckets.iter().map(|b| b.load(Ordering::Relaxed)).sum();
            if total == 0 {
                continue;
            }
            let mut cum = 0;
            for (b, bound) in LATENCY_BUCKETS.iter().enumerate() {
                cum += s.buckets[b].load(Ordering::Relaxed);
                let _ = writeln!(out, "awanfs_background_tick_seconds_bucket{{task=\"{}\",le=\"{}\"}} {}", name, bound, cum);
            }
            let _ = writeln!(out, "awanfs_background_tick_seconds_bucket{{task=\"{}\",le=\"+Inf\"}} {}", name, total);
            let _ = writeln!(out, "awanfs_background_tick_seconds_sum{{task=\"{}\"}} {}", name, s.sum_us.load(Ordering::Relaxed) as f64 / 1e6);
            let _ = writeln!(out, "awanfs_background_tick_seconds_count{{task=\"{}\"}} {}", name, total);
        }
        out.push_str("# HELP awanfs_durability_writes_total Object writes committed by effective durability mode (#359).\n# TYPE awanfs_durability_writes_total counter\n");
        for mode in [
            crate::volume::Durability::Group,
            crate::volume::Durability::Fast,
            crate::volume::Durability::Strict,
        ] {
            let n = self.durability_writes[mode.code() as usize].load(Ordering::Relaxed);
            let _ = writeln!(out, "awanfs_durability_writes_total{{mode=\"{}\"}} {}", mode.as_str(), n);
        }
        let _ = writeln!(
            out,
            "# HELP awanfs_erasure_degraded_reads_total GET requests served via Reed-Solomon reconstruction (#27).\n# TYPE awanfs_erasure_degraded_reads_total counter\nawanfs_erasure_degraded_reads_total {}",
            self.erasure_degraded_reads.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_erasure_reconstructions_total Erasure-coded stripes reconstructed from parity (#27).\n# TYPE awanfs_erasure_reconstructions_total counter\nawanfs_erasure_reconstructions_total {}",
            self.erasure_reconstructions.load(Ordering::Relaxed)
        );
        out.push_str("# HELP awanfs_tls_handshakes_total Completed TLS handshakes, by negotiated key-exchange group (#900).\n# TYPE awanfs_tls_handshakes_total counter\n");
        for (i, group) in TLS_KX_GROUPS.iter().enumerate() {
            let n = self.tls_handshakes[i].load(Ordering::Relaxed);
            if n > 0 {
                let _ = writeln!(out, "awanfs_tls_handshakes_total{{kx_group=\"{}\"}} {}", group, n);
            }
        }
        let _ = writeln!(
            out,
            "# HELP awanfs_tls_pq_rejected_total TLS connections rejected under --require-pq-tls for failing to negotiate X25519MLKEM768 (#900).\n# TYPE awanfs_tls_pq_rejected_total counter\nawanfs_tls_pq_rejected_total {}",
            self.tls_pq_rejected_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_notary_unattested_compliance_total Committed COMPLIANCE Object-Lock writes whose detached notary receipt failed to persist (#900).\n# TYPE awanfs_notary_unattested_compliance_total counter\nawanfs_notary_unattested_compliance_total {}",
            self.notary_unattested_compliance_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_notary_pending_volume_roots Rolled or sealed volumes waiting for detached sealed_volume_root notary receipt issuance (#900).\n# TYPE awanfs_notary_pending_volume_roots gauge\nawanfs_notary_pending_volume_roots {}",
            self.notary_pending_volume_roots.load(Ordering::Relaxed)
        );
        let sinks = self.sinks.read();
        out.push_str("# HELP awanfs_sink_events_delivered_total External async sink records successfully delivered (#870).\n# TYPE awanfs_sink_events_delivered_total counter\n");
        for (name, s) in sinks.iter() {
            let escaped = name.replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(out, "awanfs_sink_events_delivered_total{{sink=\"{}\"}} {}", escaped, s.delivered());
        }
        out.push_str("# HELP awanfs_sink_events_dropped_total External async sink records dropped because the bounded queue was full (#870).\n# TYPE awanfs_sink_events_dropped_total counter\n");
        for (name, s) in sinks.iter() {
            let escaped = name.replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(out, "awanfs_sink_events_dropped_total{{sink=\"{}\"}} {}", escaped, s.dropped());
        }
        out.push_str("# HELP awanfs_sink_delivery_errors_total External async sink delivery failures due to I/O, HTTP, TLS, or SSRF errors (#870).\n# TYPE awanfs_sink_delivery_errors_total counter\n");
        for (name, s) in sinks.iter() {
            let escaped = name.replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(out, "awanfs_sink_delivery_errors_total{{sink=\"{}\"}} {}", escaped, s.errors());
        }
        out.push_str("# HELP awanfs_sink_queue_lag Current number of queued records waiting for external sink delivery (#870).\n# TYPE awanfs_sink_queue_lag gauge\n");
        for (name, s) in sinks.iter() {
            let escaped = name.replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(out, "awanfs_sink_queue_lag{{sink=\"{}\"}} {}", escaped, s.queue_lag());
        }
        out.push_str("# HELP awanfs_sink_queue_lag_high_water Peak observed external sink queue lag since server startup (#870).\n# TYPE awanfs_sink_queue_lag_high_water gauge\n");
        for (name, s) in sinks.iter() {
            let escaped = name.replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(out, "awanfs_sink_queue_lag_high_water{{sink=\"{}\"}} {}", escaped, s.queue_lag_high_water());
        }
    }
}
