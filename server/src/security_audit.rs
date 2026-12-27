//! Structured real-time security & compliance audit event sink (`#901`, Owner Decision Option A).
//!
//! Reuses the shared [`crate::sink::AsyncSink`] transport (NDJSON file `file://`/`ndjson+file://`,
//! HMAC-SHA256 signed HTTP/HTTPS webhook, and mTLS RFC 5424/5425 Syslog) on an independent CLI/env
//! configuration (`--security-audit-sink`, `--security-audit-strict`) and independent Prometheus
//! metrics (`sink="security_audit"` + `awanfs_security_audit_strict_rejections_total`), so commit
//! notifications (`--event-sink`, `#870`) and security audit trails never interfere.
//!
//! Secret hygiene is enforced at two independent layers:
//! 1. **Schema-level exclusion:** [`SecurityAuditEvent`] carries no raw request headers, SigV4
//!    signatures, presigned tokens, secret keys, or SSE-C customer key/MD5 fields.
//! 2. **Runtime scrubbing:** every emitted event passes through [`SecretRegistry`] (process-level
//!    root/IAM/webhook secrets) plus [`RequestSecrets`] (per-request `Authorization`,
//!    `X-Amz-Signature`, `X-Amz-Security-Token`, and SSE-C customer key/MD5 values), guaranteeing
//!    zero leakage even if an adversarial caller embeds secret material inside a URI or object key.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use hyper::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::clock::Clock;
use crate::metrics::SinkMetrics;
use crate::sink::{
    format_rfc3339_utc_ns, AsyncSink, DeliveryMode, SecretRegistry, SinkEmitError,
    ValidatedSinkConfig,
};

/// Schema version stamped on every [`SecurityAuditEvent`].
pub const SECURITY_AUDIT_SCHEMA_VERSION: u32 = 1;
/// Logical sink name used in `X-AwanFS-Sink` and Prometheus `sink="..."` labels.
pub const SECURITY_AUDIT_SINK_NAME: &str = "security_audit";
/// RFC 5424 MSGID used when delivering security audit records over `syslog+tls://`.
pub const SECURITY_AUDIT_MSG_ID: &str = "security-audit";

/// RFC 5424 `authpriv` (security/authorization) facility = 10 (`10 * 8 = 80`).
const SYSLOG_FACILITY_AUTHPRIV: u8 = 10;

/// The five security & compliance audit event categories defined in `#901`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityAuditCategory {
    /// Category 1: 401/403/400 SigV4, presigned-URL, PostObject, IAM/policy authz, admin
    /// DNS-rebinding, and mTLS SPIFFE authentication/authorization denials.
    AuthDenial,
    /// Category 2: Object Lock configuration, retention, legal hold, governance bypass uses, and
    /// refused `COMPLIANCE` delete/overwrite attempts.
    ObjectLock,
    /// Category 3: `ClockGuard` forward wall-clock jump freezes and recoveries.
    ClockGuard,
    /// Category 4: Background and read-path scrub corrupt-needle / corrupt-EC-shard detections.
    ScrubIntegrity,
    /// Category 5: `--sse-kms` / IAM key-config reloads, bucket security configuration mutations,
    /// and SSE-C write audit metadata (strictly excluding customer key bytes).
    ConfigAndKeyChange,
}

/// Severity mapped to RFC 5424 `authpriv` PRI (`80 + severity_code`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityAuditSeverity {
    Info,
    Notice,
    Warning,
    Error,
    Critical,
}

impl SecurityAuditSeverity {
    /// RFC 5424 PRI value under facility `10` (`authpriv`).
    pub const fn syslog_pri(self) -> u8 {
        let sev = match self {
            Self::Critical => 2,
            Self::Error => 3,
            Self::Warning => 4,
            Self::Notice => 5,
            Self::Info => 6,
        };
        SYSLOG_FACILITY_AUTHPRIV * 8 + sev
    }
}

/// Outcome recorded on a [`SecurityAuditEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityAuditOutcome {
    Allowed,
    Denied,
    Detected,
    Frozen,
    Recovered,
    Reloaded,
    Failed,
}

/// Single-line NDJSON / RFC 5424 security & compliance audit record (`schema_version = 1`).
///
/// By construction, this schema has no fields for raw HTTP headers, SigV4 signatures, presigned
/// tokens, secret keys, or SSE-C customer keys/MD5 digests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityAuditEvent {
    pub schema_version: u32,
    pub seq: u64,
    pub timestamp_ns: u64,
    pub timestamp: String,
    pub category: SecurityAuditCategory,
    pub event_type: String,
    pub severity: SecurityAuditSeverity,
    pub outcome: SecurityAuditOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub details: Map<String, Value>,
}

impl SecurityAuditEvent {
    /// Creates a new audit event with `schema_version = 1` (`seq` and timestamps are filled by
    /// [`SecurityAuditSink::emit`] when left at `0` / empty).
    pub fn new(
        category: SecurityAuditCategory,
        event_type: impl Into<String>,
        severity: SecurityAuditSeverity,
        outcome: SecurityAuditOutcome,
    ) -> Self {
        Self {
            schema_version: SECURITY_AUDIT_SCHEMA_VERSION,
            seq: 0,
            timestamp_ns: 0,
            timestamp: String::new(),
            category,
            event_type: event_type.into(),
            severity,
            outcome,
            request_id: crate::request_log::current_request_id(),
            operation: None,
            method: None,
            bucket: None,
            key: None,
            version_id: None,
            principal: crate::request_log::current_principal(),
            source_ip: None,
            auth_type: None,
            http_status: None,
            error_code: None,
            reason: None,
            details: Map::new(),
        }
    }

    pub fn with_operation(mut self, op: impl Into<String>) -> Self {
        let s = op.into();
        if !s.is_empty() {
            self.operation = Some(s);
        }
        self
    }

    pub fn with_method(mut self, method: impl Into<String>) -> Self {
        let s = method.into();
        if !s.is_empty() {
            self.method = Some(s);
        }
        self
    }

    pub fn with_bucket(mut self, bucket: Option<&str>) -> Self {
        self.bucket = bucket.filter(|s| !s.is_empty()).map(str::to_string);
        self
    }

    pub fn with_key(mut self, key: Option<&str>) -> Self {
        self.key = key.filter(|s| !s.is_empty()).map(str::to_string);
        self
    }

    pub fn with_version_id(mut self, vid: Option<&str>) -> Self {
        self.version_id = vid.filter(|s| !s.is_empty()).map(str::to_string);
        self
    }

    pub fn with_principal(mut self, principal: Option<String>) -> Self {
        self.principal = principal.filter(|s| !s.is_empty() && s != "-");
        self
    }

    pub fn with_source_ip(mut self, ip: Option<String>) -> Self {
        self.source_ip = ip.filter(|s| !s.is_empty());
        self
    }

    pub fn with_auth_type(mut self, auth_type: impl Into<String>) -> Self {
        let s = auth_type.into();
        if !s.is_empty() {
            self.auth_type = Some(s);
        }
        self
    }

    pub fn with_http_status(mut self, status: u16) -> Self {
        self.http_status = Some(status);
        self
    }

    pub fn with_error_code(mut self, code: impl Into<String>) -> Self {
        let s = code.into();
        if !s.is_empty() {
            self.error_code = Some(s);
        }
        self
    }

    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        let s = reason.into();
        if !s.is_empty() {
            self.reason = Some(s);
        }
        self
    }

    pub fn with_detail(mut self, key: impl Into<String>, val: Value) -> Self {
        self.details.insert(key.into(), val);
        self
    }
}

/// Zeroizing container of per-request sensitive header/query values extracted solely to scrub
/// them from any emitted audit record (`#901`).
#[derive(Default)]
pub struct RequestSecrets {
    values: Vec<String>,
}

impl fmt::Debug for RequestSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestSecrets")
            .field("count", &self.values.len())
            .finish()
    }
}

impl Drop for RequestSecrets {
    fn drop(&mut self) {
        for v in &mut self.values {
            crate::sse::zeroize_string(v);
        }
    }
}

impl RequestSecrets {
    fn push(&mut self, raw: &str) {
        let trimmed = raw.trim();
        if trimmed.len() >= 6 && !self.values.iter().any(|s| s == trimmed) {
            self.values.push(trimmed.to_string());
        }
    }

    /// Extracts raw sensitive credential/key tokens from HTTP headers and query string so the
    /// audit redactor guarantees zero literal bytes ever appear in an emitted record.
    pub fn from_request(headers: &HeaderMap, query: &str) -> Self {
        let mut out = Self::default();
        for name in [
            "authorization",
            "proxy-authorization",
            "x-amz-security-token",
            crate::sse::HDR_SSE_C_KEY,
            crate::sse::HDR_SSE_C_KEY_MD5,
            crate::sse::HDR_COPY_SSE_C_KEY,
            crate::sse::HDR_COPY_SSE_C_KEY_MD5,
        ] {
            for hv in headers.get_all(name) {
                if let Ok(s) = hv.to_str() {
                    out.push(s);
                    // Also capture the bare SigV4 Signature=<hex> value inside Authorization.
                    if name == "authorization" {
                        if let Some(rest) = s.split("Signature=").nth(1) {
                            let sig = rest.split([',', ' ', '\t']).next().unwrap_or("");
                            out.push(sig);
                        }
                    }
                }
            }
        }
        if !query.is_empty() {
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("x-amz-signature")
                        || k.eq_ignore_ascii_case("x-amz-security-token")
                        || k.eq_ignore_ascii_case("signature")
                    {
                        out.push(v);
                        let dec = percent_decode_simple(v);
                        if dec != v {
                            out.push(&dec);
                        }
                    }
                }
            }
        }
        out
    }

    pub fn push_extra(&mut self, secret: &str) {
        self.push(secret);
    }

    pub fn as_slices(&self) -> Vec<&str> {
        self.values.iter().map(String::as_str).collect()
    }

    pub fn into_vec(mut self) -> Vec<String> {
        std::mem::take(&mut self.values)
    }
}

fn percent_decode_simple(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (
                crate::names::hex_digit(bytes[i + 1]),
                crate::names::hex_digit(bytes[i + 2]),
            ) {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Live security & compliance audit sink attached to [`crate::s3_api::S3ServiceState`] (`#901`).
pub struct SecurityAuditSink {
    sink: Arc<AsyncSink>,
    clock: Arc<dyn Clock>,
    secrets: Arc<SecretRegistry>,
    seq: AtomicU64,
    strict_rejections: AtomicU64,
}

impl SecurityAuditSink {
    /// Starts the async security audit sink worker, attaching `secrets` for process-wide runtime
    /// redaction.
    pub fn start(
        mut validated: ValidatedSinkConfig,
        metrics: Arc<SinkMetrics>,
        clock: Arc<dyn Clock>,
        secrets: Arc<SecretRegistry>,
    ) -> Result<Arc<Self>, String> {
        validated.config.secret_registry = Some(Arc::clone(&secrets));
        let sink = AsyncSink::start(validated, metrics, Arc::clone(&clock))?;
        Ok(Arc::new(Self {
            sink,
            clock,
            secrets,
            seq: AtomicU64::new(0),
            strict_rejections: AtomicU64::new(0),
        }))
    }

    pub fn sink(&self) -> &Arc<AsyncSink> {
        &self.sink
    }

    pub fn secret_registry(&self) -> &Arc<SecretRegistry> {
        &self.secrets
    }

    pub fn is_strict(&self) -> bool {
        self.sink.delivery_mode() == DeliveryMode::StrictFailClosed
    }

    pub fn is_degraded(&self) -> bool {
        self.sink.is_degraded()
    }

    pub fn strict_rejections(&self) -> u64 {
        self.strict_rejections.load(Ordering::Relaxed)
    }

    /// Pre-mutation fail-closed admission gate for `--security-audit-strict`.
    /// Always succeeds in default bounded-drop mode; in strict mode fails with
    /// [`SinkEmitError::DeliveryDegraded`], [`SinkEmitError::QueueFull`], or [`SinkEmitError::Closed`]
    /// and increments `strict_rejections` (without inflating `dropped`).
    pub fn check_strict_admission(&self) -> Result<(), SinkEmitError> {
        match self.sink.check_strict_ready() {
            Ok(()) => Ok(()),
            Err(e) => {
                self.strict_rejections.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Reserves `slots` real bounded-channel permits pre-mutation in strict mode (`#901`).
    /// Increments `strict_rejections` on refusal without inflating `awanfs_sink_events_dropped_total`.
    pub fn reserve_strict_admission(
        &self,
        slots: usize,
    ) -> Result<Option<crate::sink::StrictReservation>, SinkEmitError> {
        match self.sink.reserve_strict(slots) {
            Ok(res) => Ok(res),
            Err(e) => {
                self.strict_rejections.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Stamps sequence number and RFC 3339 timestamp, scrubs against `SecretRegistry` +
    /// task-local request secrets + `extra_secrets`, and enqueues `event` non-blockingly
    /// (consuming a pre-reserved strict permit when installed on the request task).
    pub fn emit(
        &self,
        mut event: SecurityAuditEvent,
        extra_secrets: &[&str],
    ) -> Result<(), SinkEmitError> {
        event.schema_version = SECURITY_AUDIT_SCHEMA_VERSION;
        event.seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if event.timestamp_ns == 0 {
            event.timestamp_ns = self.clock.now_ns();
        }
        if event.timestamp.is_empty() {
            event.timestamp = format_rfc3339_utc_ns(event.timestamp_ns);
        }
        let pri = event.severity.syslog_pri();
        let record = crate::request_log::with_request_secrets(|task_secrets| {
            if task_secrets.is_empty() {
                self.sink.serialize_record_with_secrets(
                    &event,
                    extra_secrets,
                    SECURITY_AUDIT_MSG_ID,
                    Some(pri),
                )
            } else {
                let mut combined: Vec<&str> =
                    Vec::with_capacity(extra_secrets.len() + task_secrets.len());
                combined.extend_from_slice(extra_secrets);
                combined.extend(task_secrets.iter().map(String::as_str));
                self.sink.serialize_record_with_secrets(
                    &event,
                    &combined,
                    SECURITY_AUDIT_MSG_ID,
                    Some(pri),
                )
            }
        })?;
        match crate::request_log::try_send_with_strict_reservation(record) {
            Ok(()) => Ok(()),
            Err(record) => self.sink.try_emit(record),
        }
    }

    /// Convenience wrapper accepting [`RequestSecrets`].
    pub fn emit_with_request_secrets(
        &self,
        event: SecurityAuditEvent,
        req_secrets: &RequestSecrets,
    ) -> Result<(), SinkEmitError> {
        let slices = req_secrets.as_slices();
        self.emit(event, &slices)
    }

    /// Drains queued audit events up to `timeout` on graceful server shutdown.
    pub async fn shutdown(&self, timeout: Duration) -> bool {
        self.sink.shutdown(timeout).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ManualClock;
    use crate::profile::Profile;
    use crate::sink::{SinkConfig, SinkTarget};
    use hyper::header::{HeaderName, HeaderValue};

    #[test]
    fn syslog_pri_uses_authpriv_facility() {
        assert_eq!(SecurityAuditSeverity::Critical.syslog_pri(), 82);
        assert_eq!(SecurityAuditSeverity::Error.syslog_pri(), 83);
        assert_eq!(SecurityAuditSeverity::Warning.syslog_pri(), 84);
        assert_eq!(SecurityAuditSeverity::Notice.syslog_pri(), 85);
        assert_eq!(SecurityAuditSeverity::Info.syslog_pri(), 86);
    }

    #[tokio::test]
    async fn security_audit_sink_scrubs_registered_and_request_secrets_from_all_fields() {
        let dir = std::env::temp_dir().join(format!(
            "awanfs_sec_audit_unit_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("audit.ndjson");

        let registry = Arc::new(SecretRegistry::new());
        let root_secret = "SuperSecretRootKeyUnit901NeverLeak";
        let ssec_key = "QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkI=";
        let ssec_md5 = "1234567890abcdef123456==";
        let sig_hex = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
        let presigned_sig = "presignedsecret901unitvalue";
        let sec_token = "sessiontoken901unitvalue";
        registry.register(root_secret);

        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&format!(
                "AWS4-HMAC-SHA256 Credential=AK1/20261227/us-east-1/s3/aws4_request, SignedHeaders=host, Signature={}",
                sig_hex
            ))
            .unwrap(),
        );
        hdrs.insert(
            HeaderName::from_static(crate::sse::HDR_SSE_C_KEY),
            HeaderValue::from_static(ssec_key),
        );
        hdrs.insert(
            HeaderName::from_static(crate::sse::HDR_SSE_C_KEY_MD5),
            HeaderValue::from_static(ssec_md5),
        );
        let query = format!(
            "X-Amz-Signature={}&X-Amz-Security-Token={}",
            presigned_sig, sec_token
        );
        let req_secrets = RequestSecrets::from_request(&hdrs, &query);

        let target = SinkTarget::NdjsonFile { path: path.clone() };
        let cfg = SinkConfig::new(SECURITY_AUDIT_SINK_NAME, "--security-audit-sink", target);
        let validated = cfg.validate(Profile::Default).unwrap();
        let metrics = Arc::new(SinkMetrics::new());
        let clock = Arc::new(ManualClock::new(1_735_149_600_000_000_000));
        let audit = SecurityAuditSink::start(validated, metrics, clock, registry).unwrap();

        // Adversarially stuff every secret into key/reason/details to prove runtime scrubbing catches them.
        let ev = SecurityAuditEvent::new(
            SecurityAuditCategory::ConfigAndKeyChange,
            "ssec_object_write",
            SecurityAuditSeverity::Info,
            SecurityAuditOutcome::Allowed,
        )
        .with_bucket(Some("audit-bkt"))
        .with_key(Some(&format!("obj/{}/{}/{}", ssec_key, presigned_sig, root_secret)))
        .with_reason(format!("sig={} md5={} tok={}", sig_hex, ssec_md5, sec_token))
        .with_detail("encryption", Value::String("SSE-C".to_string()));

        assert_eq!(audit.emit_with_request_secrets(ev, &req_secrets), Ok(()));
        assert!(audit.shutdown(Duration::from_secs(3)).await);

        let text = std::fs::read_to_string(&path).unwrap();
        for forbidden in [
            root_secret,
            ssec_key,
            ssec_md5,
            sig_hex,
            presigned_sig,
            sec_token,
        ] {
            assert!(
                !text.contains(forbidden),
                "secret {:?} leaked into audit record: {}",
                forbidden,
                text
            );
        }
        let parsed: SecurityAuditEvent = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(parsed.schema_version, 1);
        assert_eq!(parsed.seq, 1);
        assert_eq!(parsed.category, SecurityAuditCategory::ConfigAndKeyChange);
        assert_eq!(parsed.details.get("encryption"), Some(&Value::String("SSE-C".to_string())));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
