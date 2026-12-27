use super::OrInternalError;
use bytes::Bytes;
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE};
use hyper::{HeaderMap, Response, StatusCode};
use std::sync::Arc;

use crate::bucket_config::ConfigKind;
use crate::s3_api::{
    empty_body, full_body, read_body_verified, ResponseBody, S3ServiceState, MAX_XML_BODY,
};
use crate::sse::bucket_encryption_xml;
use crate::xml::s3_error_xml;

fn xml_error(status: StatusCode, code: &str, msg: &str, resource: &str) -> Response<ResponseBody> {
    let xml = s3_error_xml(code, msg, resource, "req-encryption");
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500()
}

pub async fn put_bucket_encryption(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    path: &str,
    headers: &HeaderMap,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let (body_bytes, _body_guard) = match read_body_verified(
        &state.body_budget,
        &state.work,
        headers,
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
    if body_bytes.is_empty() {
        return Ok(xml_error(
            StatusCode::BAD_REQUEST,
            "MalformedXML",
            "The XML you provided was not well-formed or did not validate against our published schema",
            bucket,
        ));
    }
    // A default this server cannot apply is refused here, not on every later PUT (#614, #899).
    // Malformed XML falls through to put_config, which answers it as before.
    if let Some(cfg) = std::str::from_utf8(&body_bytes)
        .ok()
        .and_then(|s| crate::sse::parse_bucket_encryption_xml(s).ok())
    {
        let kms_provider = state.kms_provider();
        if let Err(err) = crate::kms::check_bucket_default_servable_async(
            &cfg,
            state.sse_master_key.as_deref(),
            kms_provider.as_ref(),
            &state.kms_metrics,
        )
        .await
        {
            return Ok(super::object::sse_error_response(err, bucket, false));
        }
    }
    let res = {
        let mut bc = state.bucket_configs.lock();
        let res = bc.put_config(b_id, ConfigKind::Encryption, &body_bytes);
        if res.is_ok() {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "encryption",
                crate::events::CommitKind::BucketConfig,
                body_bytes.len() as u64,
            );
        }
        res
    };
    match res {
        Ok(()) => Ok(Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500()),
        Err(e) => {
            let status = StatusCode::from_u16(e.status()).unwrap_or(StatusCode::BAD_REQUEST);
            Ok(xml_error(status, e.code(), &e.to_string(), bucket))
        }
    }
}

pub async fn get_bucket_encryption(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let cfg = state.bucket_config_reader.load_bucket(b_id);
    match cfg.as_ref().and_then(|c| c.encryption()) {
        Some(enc) => Ok(Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(bucket_encryption_xml(enc))))
            .or_500()),
        None => Ok(xml_error(
            StatusCode::NOT_FOUND,
            "ServerSideEncryptionConfigurationNotFoundError",
            "The server side encryption configuration was not found",
            bucket,
        )),
    }
}

pub async fn delete_bucket_encryption(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let res = {
        let mut bc = state.bucket_configs.lock();
        let res = bc.delete_config(b_id, ConfigKind::Encryption);
        if res.is_ok() {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "encryption",
                crate::events::CommitKind::BucketConfig,
                0,
            );
        }
        res
    };
    match res {
        Ok(()) => Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500()),
        Err(e) => {
            let status =
                StatusCode::from_u16(e.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            Ok(xml_error(status, e.code(), &e.to_string(), bucket))
        }
    }
}
