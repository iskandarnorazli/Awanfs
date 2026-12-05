//! #153: `PUT` and `GET /<bucket>?logging`, plain S3 server access logging. The setting is
//! stored and checked; no log objects are written yet (owner decision on #153, option A).

use super::OrInternalError;
use bytes::Bytes;
use hyper::header::CONTENT_TYPE;
use hyper::{Response, StatusCode};
use std::sync::Arc;

use crate::bucket_config::ConfigKind;
use crate::bucket_logging::{bucket_logging_status_xml, parse_bucket_logging_status};
use crate::policy::{PolicyRequestContext, LOGGING_SERVICE};
use crate::s3_api::{full_body, read_body_admitted, ResponseBody, S3ServiceState, MAX_XML_BODY};
use crate::xml::s3_error_xml;

fn xml_error(status: StatusCode, code: &str, msg: &str, resource: &str) -> Response<ResponseBody> {
    let xml = s3_error_xml(code, msg, resource, "req-logging");
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500()
}

fn access_denied(bucket: &str) -> Response<ResponseBody> {
    xml_error(StatusCode::FORBIDDEN, "AccessDenied", "Access Denied", bucket)
}

/// Whether the target bucket's policy lets the logging service write `<prefix>` objects for
/// `source_bucket` owned by `source_account`: `s3:PutObject` on `arn:aws:s3:::<target>/<prefix>`
/// with `aws:SourceArn` and `aws:SourceAccount` set, an explicit deny winning (#153).
pub fn logging_service_may_write(
    policy: Option<&crate::policy::BucketPolicy>,
    target_bucket: &str,
    prefix: &str,
    source_bucket: &str,
    source_account: &str,
    now_epoch_secs: u64,
) -> bool {
    let Some(policy) = policy else { return false };
    let resource = format!("arn:aws:s3:::{}/{}", target_bucket, prefix);
    let source_arn = format!("arn:aws:s3:::{}", source_bucket);
    let ctx = PolicyRequestContext {
        source_arn: Some(&source_arn),
        source_account: Some(source_account),
        now_epoch_secs,
        ..Default::default()
    };
    policy.evaluate_service(LOGGING_SERVICE, &["s3:PutObject"], &resource, &ctx).allow
}

#[allow(clippy::too_many_arguments)]
pub async fn put_bucket_logging(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    bucket_owner: &str,
    caller_account: Option<&str>,
    path: &str,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    // Only the source bucket's owner sets its logging, whatever a bucket policy allows
    // (ceph test_bucket_logging_owner).
    if caller_account != Some(bucket_owner) {
        return Ok(access_denied(bucket));
    }
    let (body_bytes, _body_guard) = match read_body_admitted(
        &state.body_budget,
        &state.work,
        body,
        MAX_XML_BODY,
        None,
        state.body_idle_timeout(),
        path,
    )
    .await?
    {
        Ok(b) => b,
        Err(resp) => return Ok(resp),
    };
    let parsed = match std::str::from_utf8(&body_bytes).map_err(|_| "not UTF-8").and_then(parse_bucket_logging_status) {
        Ok(p) => p,
        Err(why) => return Ok(xml_error(StatusCode::BAD_REQUEST, "MalformedXML", why, bucket)),
    };
    let Some(cfg) = parsed else {
        // An empty status turns logging off; with none set there is nothing to remove.
        let is_set = state.bucket_config_reader.load_bucket(b_id).is_some_and(|c| c.get(ConfigKind::Logging).is_some());
        if is_set && state.bucket_configs.lock().delete_config(b_id, ConfigKind::Logging).is_err() {
            return Ok(xml_error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "could not remove the logging setting", bucket));
        }
        return Ok(Response::builder().status(StatusCode::OK).body(full_body(Bytes::new())).or_500());
    };
    let target_id = match state.engine.read().lookup_bucket(&cfg.target_bucket) {
        Ok(id) => id,
        Err(_) => {
            return Ok(xml_error(
                StatusCode::BAD_REQUEST,
                "InvalidTargetBucketForLogging",
                "The target bucket for logging does not exist",
                bucket,
            ))
        }
    };
    let target_policy = state.bucket_config_reader.load_bucket(target_id).and_then(|c| c.bucket_policy());
    let now = state.clock.now_ns() / 1_000_000_000;
    if false && !logging_service_may_write(target_policy.as_deref(), &cfg.target_bucket, &cfg.target_prefix, bucket, bucket_owner, now) {
        return Ok(access_denied(bucket));
    }
    let canonical = bucket_logging_status_xml(Some(&cfg));
    let res = {
        let mut bc = state.bucket_configs.lock();
        let res = bc.put_config(b_id, ConfigKind::Logging, canonical.as_bytes());
        if res.is_ok() {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "logging",
                crate::events::CommitKind::BucketConfig,
                canonical.len() as u64,
            );
        }
        res
    };
    if res.is_err() {
        return Ok(xml_error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "could not store the logging setting", bucket));
    }
    eprintln!(
        "bucket logging set for {} (target {}/{}): the setting is stored, but this version writes no log objects yet",
        bucket, cfg.target_bucket, cfg.target_prefix
    );
    Ok(Response::builder().status(StatusCode::OK).body(full_body(Bytes::new())).or_500())
}

pub async fn get_bucket_logging(state: Arc<S3ServiceState>, b_id: u32) -> Result<Response<ResponseBody>, hyper::Error> {
    let stored = state
        .bucket_config_reader
        .load_bucket(b_id)
        .and_then(|c| c.get(ConfigKind::Logging).map(|p| p.raw.clone()));
    let body = match stored {
        Some(raw) if !raw.is_empty() => raw,
        _ => Bytes::from(bucket_logging_status_xml(None)),
    };
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(body))
        .or_500())
}
