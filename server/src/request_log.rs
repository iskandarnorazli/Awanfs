//! Per-request IDs and one JSON log line per request (#41).
//!
//! The ID is returned in `x-amz-request-id` and written into every error body's
//! `<RequestId>` (through a task-local, so the handlers need not pass it around). Log lines
//! go to a sink the embedder sets; the `awanfs` binary writes them to stderr.
//! The issue asked for the `tracing` crate; it is not in the lockfile and this change adds no
//! dependency, so the line is written directly. Same fields.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

struct ZeroizedSecrets(Vec<String>);

impl Drop for ZeroizedSecrets {
    fn drop(&mut self) {
        for s in &mut self.0 {
            crate::sse::zeroize_string(s);
        }
    }
}

tokio::task_local! {
    static REQUEST_ID: String;
    static ERROR_CODE: std::cell::RefCell<Option<String>>;
    static AUTHZ_REASON: std::cell::RefCell<Option<&'static str>>;
    static PRINCIPAL: std::cell::RefCell<Option<String>>;
    static REQUEST_SECRETS: std::cell::RefCell<ZeroizedSecrets>;
    static STRICT_PERMITS: std::cell::RefCell<Option<crate::sink::StrictReservation>>;
}

/// Receives one finished JSON log line, without the newline.
pub type LogSink = Arc<dyn Fn(&str) + Send + Sync>;

static COUNTER: AtomicU64 = AtomicU64::new(1);

/// A sink that never makes its caller wait (#138, owner decision 2026-11-14). Lines go into a
/// queue of `capacity` lines that one background thread drains with `write`; when the queue is
/// full the line is dropped and `dropped` counts it. The request log used to call eprintln!
/// inline, so a stderr nobody read stopped every request behind it.
pub fn bounded_sink<W>(capacity: usize, dropped: Arc<AtomicU64>, mut write: W) -> LogSink
where
    W: FnMut(&str) + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel::<String>(capacity);
    std::thread::Builder::new()
        .name("awanfs-log".to_string())
        .spawn(move || {
            for line in rx {
                write(&line);
            }
        })
        .expect("spawn the log writer thread");
    Arc::new(move |line: &str| {
        if tx.try_send(line.to_string()).is_err() {
            dropped.fetch_add(1, Ordering::Relaxed);
        }
    })
}

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

/// 24 upper-case hex digits into a stack buffer.
pub(crate) fn new_request_id_buf() -> [u8; 24] {
    static START: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let start = *START.get_or_init(|| SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)) as u32;
    let ctr = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut buf = [0u8; 24];
    for (i, &b) in start.to_be_bytes().iter().enumerate() {
        buf[i * 2] = HEX_UPPER[(b >> 4) as usize];
        buf[i * 2 + 1] = HEX_UPPER[(b & 0x0f) as usize];
    }
    for (i, &b) in ctr.to_be_bytes().iter().enumerate() {
        buf[8 + i * 2] = HEX_UPPER[(b >> 4) as usize];
        buf[8 + i * 2 + 1] = HEX_UPPER[(b & 0x0f) as usize];
    }
    buf
}

/// 24 upper-case hex digits: the process start time in seconds and a counter, so IDs are
/// unique within a process and do not repeat across restarts.
pub fn new_request_id() -> String {
    let buf = new_request_id_buf();
    std::str::from_utf8(&buf).expect("ASCII request ID").to_owned()
}

/// The ID of the request this task is answering, if any.
pub fn current_request_id() -> Option<String> {
    REQUEST_ID.try_with(|id| id.clone()).ok()
}

/// Runs `fut` with `id` as the current request ID. Returns its output, the S3 error code
/// of the last error body written while it ran, and the authorization audit reason if recorded.
pub async fn with_request_id<F: std::future::Future>(id: String, fut: F) -> (F::Output, Option<String>, Option<&'static str>) {
    STRICT_PERMITS
        .scope(std::cell::RefCell::new(None), async move {
            REQUEST_SECRETS
                .scope(std::cell::RefCell::new(ZeroizedSecrets(Vec::new())), async move {
                    PRINCIPAL
                        .scope(std::cell::RefCell::new(None), async move {
                            AUTHZ_REASON
                                .scope(std::cell::RefCell::new(None), async move {
                                    ERROR_CODE
                                        .scope(std::cell::RefCell::new(None), async move {
                                            let out = REQUEST_ID.scope(id, fut).await;
                                            let err = ERROR_CODE.with(|c| c.borrow().clone());
                                            let reason = AUTHZ_REASON.with(|r| *r.borrow());
                                            (out, err, reason)
                                        })
                                        .await
                                })
                                .await
                        })
                        .await
                })
                .await
        })
        .await
}

/// RAII guard clearing any unused strict audit permits when the guarded request exits (#901).
pub struct StrictPermitGuard {
    _private: (),
}

impl Drop for StrictPermitGuard {
    fn drop(&mut self) {
        let _ = STRICT_PERMITS.try_with(|slot| {
            slot.borrow_mut().take();
        });
    }
}

/// Installs pre-reserved strict audit channel permits for the current request task (#901).
pub fn install_strict_reservation(res: crate::sink::StrictReservation) -> StrictPermitGuard {
    let _ = STRICT_PERMITS.try_with(|slot| {
        *slot.borrow_mut() = Some(res);
    });
    StrictPermitGuard { _private: () }
}

/// Consumes one pre-reserved strict audit permit to send `record` without any TOCTOU drop.
/// Returns `Err(record)` when no reserved permit is installed or all reserved permits were spent.
pub fn try_send_with_strict_reservation(
    record: crate::sink::SinkRecord,
) -> Result<(), crate::sink::SinkRecord> {
    let mut rec = Some(record);
    let sent = STRICT_PERMITS
        .try_with(|slot| {
            if let Some(res) = slot.borrow_mut().as_mut() {
                if let Some(r) = rec.take() {
                    match res.try_send(r) {
                        Ok(()) => return true,
                        Err(returned) => rec = Some(returned),
                    }
                }
            }
            false
        })
        .unwrap_or(false);
    if sent {
        Ok(())
    } else {
        Err(rec.expect("record preserved when strict permit was not used"))
    }
}

/// Called by `s3_error_xml`: remembers the error code for the access log.
pub fn note_error_code(code: &str) {
    let _ = ERROR_CODE.try_with(|c| *c.borrow_mut() = Some(code.to_string()));
}

/// Called by `ops::authorize`: remembers the authorization audit reason for the request log.
pub fn note_authz_reason(reason: &'static str) {
    let _ = AUTHZ_REASON.try_with(|r| *r.borrow_mut() = Some(reason));
}

/// Records the authenticated caller principal on the current request task (#159).
pub fn note_principal(principal: impl Into<String>) {
    let p = principal.into();
    let _ = PRINCIPAL.try_with(|slot| *slot.borrow_mut() = Some(p));
}

/// Records zeroized per-request secret strings so any security audit event emitted anywhere in
/// this request task automatically scrubs them (#901).
pub fn note_request_secrets(secrets: Vec<String>) {
    let _ = REQUEST_SECRETS.try_with(|slot| {
        let mut guard = slot.borrow_mut();
        for s in secrets {
            if !guard.0.iter().any(|existing| existing == &s) {
                guard.0.push(s);
            }
        }
    });
}

/// Invokes `f` with the per-request secret slices recorded for the current request task (#901).
pub fn with_request_secrets<R>(f: impl FnOnce(&[String]) -> R) -> R {
    let mut f = Some(f);
    match REQUEST_SECRETS.try_with(|slot| {
        f.take()
            .map(|cb| cb(&slot.borrow().0))
            .expect("with_request_secrets closure called once")
    }) {
        Ok(res) => res,
        Err(_) => f
            .take()
            .expect("with_request_secrets fallback called once")(&[]),
    }
}

/// Returns the S3 error code recorded for the current request task, if any (#901).
pub fn current_error_code() -> Option<String> {
    ERROR_CODE.try_with(|c| c.borrow().clone()).ok().flatten()
}

/// Returns the authorization audit reason recorded for the current request task, if any (#901).
pub fn current_authz_reason() -> Option<&'static str> {
    AUTHZ_REASON.try_with(|r| *r.borrow()).ok().flatten()
}

/// Returns the caller principal recorded for the current request task, if any (#159).
pub fn current_principal() -> Option<String> {
    PRINCIPAL.try_with(|slot| slot.borrow().clone()).ok().flatten()
}

/// The access key a request claims: `Credential=<key>/...` in the Authorization header or
/// `X-Amz-Credential=<key>%2F...` in the query. `-` when there is none.
pub fn claimed_access_key(authorization: Option<&str>, query: &str) -> String {
    if let Some(a) = authorization {
        if let Some(rest) = a.split("Credential=").nth(1) {
            if let Some(k) = rest.split('/').next().filter(|k| !k.is_empty()) {
                return k.to_string();
            }
        }
    }
    for pair in query.split('&') {
        if let Some(v) = pair.strip_prefix("X-Amz-Credential=") {
            let decoded = v.replace("%2F", "/").replace("%2f", "/");
            if let Some(k) = decoded.split('/').next().filter(|k| !k.is_empty()) {
                return k.to_string();
            }
        }
    }
    "-".to_string()
}

/// One line in the Amazon S3 server access log format (space separated, `-` for none,
/// quoted where S3 quotes). Fields AwanFS has no value for are `-`.
#[allow(clippy::too_many_arguments)]
pub fn s3_access_log_line(
    bucket: &str,
    remote_ip: &str,
    requester: &str,
    request_id: &str,
    operation: &str,
    key: &str,
    request_uri: &str,
    status: u16,
    error_code: Option<&str>,
    bytes_sent: u64,
    total_ms: u64,
    user_agent: &str,
    host: &str,
    sig_version: &str,
    auth_type: &str,
) -> String {
    let now = crate::clock::Clock::now_ns(&crate::clock::SystemClock) / 1_000_000_000;
    s3_access_log_line_at(
        bucket,
        remote_ip,
        requester,
        request_id,
        operation,
        key,
        request_uri,
        status,
        error_code,
        bytes_sent,
        total_ms,
        user_agent,
        host,
        sig_version,
        auth_type,
        now,
    )
}

fn sanitize_log_token(s: &str, escape_space: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            ' ' if escape_space => out.push_str("%20"),
            '"' if !escape_space => out.push_str("%22"),
            '\r' => out.push_str("%0D"),
            '\n' => out.push_str("%0A"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("%{:02X}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Redacts presigned credential query parameters (`X-Amz-Signature`, `X-Amz-Security-Token`,
/// `Signature`) from a request URI before writing to access logs (H8).
pub fn redact_uri_secrets(uri: &str) -> String {
    let Some((path, query)) = uri.split_once('?') else {
        return uri.to_string();
    };
    let mut out = String::with_capacity(uri.len());
    out.push_str(path);
    out.push('?');
    for (idx, part) in query.split('&').enumerate() {
        if idx > 0 {
            out.push('&');
        }
        if let Some((k, _)) = part.split_once('=') {
            if k.eq_ignore_ascii_case("x-amz-signature")
                || k.eq_ignore_ascii_case("x-amz-security-token")
                || k.eq_ignore_ascii_case("signature")
            {
                out.push_str(k);
                out.push_str("=REDACTED");
                continue;
            }
        }
        out.push_str(part);
    }
    out
}

#[allow(clippy::too_many_arguments)]
pub fn s3_access_log_line_at(
    bucket: &str,
    remote_ip: &str,
    requester: &str,
    request_id: &str,
    operation: &str,
    key: &str,
    request_uri: &str,
    status: u16,
    error_code: Option<&str>,
    bytes_sent: u64,
    total_ms: u64,
    user_agent: &str,
    host: &str,
    sig_version: &str,
    auth_type: &str,
    now_secs: u64,
) -> String {
    let dash = |s: &str| if s.is_empty() { "-".to_string() } else { sanitize_log_token(s, true) };
    let quote = |s: &str| format!("\"{}\"", sanitize_log_token(s, false));
    let safe_uri = redact_uri_secrets(request_uri);
    format!(
        "- {} [{}] {} {} {} {} {} {} {} {} {} - {} - - {} - - {} - {} {} -",
        dash(bucket),
        clf_time(now_secs),
        dash(remote_ip),
        dash(requester),
        dash(request_id),
        operation,
        dash(key),
        quote(&safe_uri),
        status,
        error_code.map(dash).unwrap_or_else(|| "-".to_string()),
        if bytes_sent == 0 { "-".to_string() } else { bytes_sent.to_string() },
        total_ms,
        quote(user_agent),
        dash(sig_version),
        dash(auth_type),
        dash(host),
    )
}

/// One line in the Amazon S3 server access log format for bucket log delivery (#802):
/// space-delimited bucket owner, bucket, `[dd/Mon/yyyy:HH:MM:SS +0000]`, remote IP, requester,
/// request ID, operation, key, `"request URI"`, HTTP status, error code, bytes sent, object size,
/// total time ms, turn-around time ms, `"referer"`, `"user-agent"`, version ID, host ID,
/// signature version, cipher suite, authentication type, host header, TLS version.
#[allow(clippy::too_many_arguments)]
pub fn s3_bucket_access_log_line(
    bucket_owner: &str,
    bucket: &str,
    now_secs: u64,
    remote_ip: &str,
    requester: &str,
    request_id: &str,
    operation: &str,
    key: &str,
    request_uri: &str,
    status: u16,
    error_code: Option<&str>,
    bytes_sent: u64,
    object_size: Option<u64>,
    total_ms: u64,
    turn_around_ms: u64,
    referer: &str,
    user_agent: &str,
    version_id: Option<&str>,
    host: &str,
    sig_version: &str,
    auth_type: &str,
) -> String {
    let dash = |s: &str| if s.is_empty() { "-".to_string() } else { sanitize_log_token(s, true) };
    let quote_or_dash = |s: &str| {
        if s.is_empty() {
            "\"-\"".to_string()
        } else {
            format!("\"{}\"", sanitize_log_token(s, false))
        }
    };
    let quote = |s: &str| format!("\"{}\"", sanitize_log_token(s, false));
    let safe_uri = redact_uri_secrets(request_uri);
    let request_uri = safe_uri.as_str();
    format!(
        "{} {} [{}] {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} - {} - {} {} -",
        dash(bucket_owner),
        dash(bucket),
        clf_time(now_secs),
        dash(remote_ip),
        dash(requester),
        dash(request_id),
        operation,
        dash(key),
        quote(request_uri),
        status,
        error_code.map(dash).unwrap_or_else(|| "-".to_string()),
        if bytes_sent == 0 { "-".to_string() } else { bytes_sent.to_string() },
        object_size.map(|v| v.to_string()).unwrap_or_else(|| "-".to_string()),
        total_ms,
        turn_around_ms,
        quote_or_dash(referer),
        quote_or_dash(user_agent),
        version_id.map(dash).unwrap_or_else(|| "-".to_string()),
        dash(sig_version),
        dash(auth_type),
        dash(host),
    )
}

/// `06/Feb/2019:00:00:38 +0000` from Unix seconds (UTC).
pub fn clf_time(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    format!("{:02}/{}/{}:{:02}:{:02}:{:02} +0000", d, MONTHS[(m - 1) as usize], y, rem / 3600, rem / 60 % 60, rem % 60)
}

#[inline]
fn push_u128_dec(out: &mut String, mut v: u128) {
    if v == 0 {
        out.push('0');
        return;
    }
    let mut buf = [0u8; 39];
    let mut pos = buf.len();
    while v > 0 {
        pos -= 1;
        buf[pos] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    out.push_str(std::str::from_utf8(&buf[pos..]).expect("ASCII decimal"));
}

#[inline]
pub fn push_json_escaped(out: &mut String, s: &str) {
    if !s.bytes().any(|b| b < 0x20 || b == b'"' || b == b'\\') {
        out.push_str(s);
        return;
    }
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let code = c as u32;
                let esc = [
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX_LOWER[((code >> 4) & 0xf) as usize],
                    HEX_LOWER[(code & 0xf) as usize],
                ];
                out.push_str(std::str::from_utf8(&esc).expect("ASCII escape"));
            }
            c => out.push(c),
        }
    }
}

pub fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    push_json_escaped(&mut out, s);
    out
}

pub struct RequestRecord<'a> {
    pub request_id: &'a str,
    pub method: &'a str,
    pub operation: &'a str,
    pub bucket: &'a str,
    pub key: &'a str,
    pub status: u16,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub duration_us: u64,
    pub authz_reason: Option<&'a str>,
}

impl RequestRecord<'_> {
    pub fn to_json(&self) -> String {
        let ts_ms = (crate::clock::Clock::now_ns(&crate::clock::SystemClock) / 1_000_000) as u128;
        self.to_json_at(ts_ms)
    }

    pub fn to_json_at(&self, ts_ms: u128) -> String {
        let cap = 224
            + self.request_id.len()
            + self.method.len()
            + self.operation.len()
            + self.bucket.len()
            + self.key.len()
            + self.authz_reason.map_or(0, |r| 18 + r.len());
        let mut out = String::with_capacity(cap);
        out.push_str("{\"ts_ms\":");
        push_u128_dec(&mut out, ts_ms);
        out.push_str(",\"level\":\"info\",\"request_id\":\"");
        push_json_escaped(&mut out, self.request_id);
        out.push_str("\",\"method\":\"");
        push_json_escaped(&mut out, self.method);
        out.push_str("\",\"operation\":\"");
        push_json_escaped(&mut out, self.operation);
        out.push_str("\",\"bucket\":\"");
        push_json_escaped(&mut out, self.bucket);
        out.push_str("\",\"key\":\"");
        push_json_escaped(&mut out, self.key);
        out.push_str("\",\"status\":");
        push_u128_dec(&mut out, self.status as u128);
        out.push_str(",\"bytes_in\":");
        push_u128_dec(&mut out, self.bytes_in as u128);
        out.push_str(",\"bytes_out\":");
        push_u128_dec(&mut out, self.bytes_out as u128);
        out.push_str(",\"duration_us\":");
        push_u128_dec(&mut out, self.duration_us as u128);
        if let Some(reason) = self.authz_reason {
            out.push_str(",\"authz_reason\":\"");
            push_json_escaped(&mut out, reason);
            out.push('"');
        }
        out.push('}');
        out
    }
}


#[cfg(test)]
mod bounded_sink_tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    #[test]
    fn a_writer_that_never_returns_does_not_make_the_caller_wait() {
        let dropped = Arc::new(AtomicU64::new(0));
        let (_hold, gate) = mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        // Takes the first line and then blocks forever, like a write into a full pipe.
        let sink = bounded_sink(8, Arc::clone(&dropped), move |_line: &str| {
            let _ = gate.lock().unwrap().recv();
        });
        let t0 = Instant::now();
        for i in 0..1000 {
            sink(&format!("line {}", i));
        }
        assert!(t0.elapsed() < Duration::from_secs(5), "1000 lines took {:?}", t0.elapsed());
        // At most 8 queued and 1 in the writer; every other line is dropped and counted.
        let d = dropped.load(Ordering::Relaxed);
        assert!((991..=1000).contains(&d), "dropped {}", d);
    }

    #[test]
    fn a_writer_that_keeps_up_gets_every_line_in_order() {
        let dropped = Arc::new(AtomicU64::new(0));
        let (tx, rx) = mpsc::channel::<String>();
        let tx = std::sync::Mutex::new(tx);
        let sink = bounded_sink(1024, Arc::clone(&dropped), move |line: &str| {
            let _ = tx.lock().unwrap().send(line.to_string());
        });
        for i in 0..500 {
            sink(&format!("{}", i));
        }
        let got: Vec<String> = (0..500).map(|_| rx.recv_timeout(Duration::from_secs(5)).unwrap()).collect();
        assert_eq!(got, (0..500).map(|i| i.to_string()).collect::<Vec<_>>());
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
    }
}
