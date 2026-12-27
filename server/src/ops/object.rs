use super::OrInternalError;
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::header::{
    ACCEPT_RANGES, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LENGTH,
    CONTENT_RANGE, CONTENT_TYPE, ETAG, EXPIRES, LAST_MODIFIED,
};
use std::collections::BTreeMap;
use hyper::{HeaderMap, Response, StatusCode};
use sha2::Digest;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::meta_index::{
    unpack_flags, unpack_part_count, CapacityReservation, AWAN_FLAG_ACTIVE, AWAN_FLAG_MULTIPART,
    AWAN_FLAG_ZERO_BYTE,
};
use crate::precondition::{
    format_http_date, parse_delete_conditions, precondition, write_precondition, ObjectFacts,
    PreconditionOutcome, WritePreconditionOutcome, DEFAULT_LAST_MODIFIED_SECS,
};
use crate::s3_api::{
    bad_request, drain_body, empty_body, engine_error_response, full_body,
    internal_error_response, md5_to_etag_hex, parse_range_header, percent_decode_path, read_body_admitted,
    request_timeout_response,
    ChunksBody, ResponseBody, S3ServiceState, CHUNK_FRAMING_SLACK, FORMAT_2_FLAGS, MAX_OBJECT_BODY,
    STREAM_PUT_MIN, VERIFY_WHILE_SENDING_MIN,
};
use crate::volume::{global_offset, VolumeError};
use crate::xml::{copy_object_result_xml, s3_error_xml};

#[allow(clippy::too_many_arguments)]
fn finish_put(
    state: &S3ServiceState,
    b_id: u32,
    bucket: &str,
    key: &str,
    old_info: Option<(u64, u64, u16)>,
    vol_offset: u64,
    payload_len: u64,
    etag_hi: u64,
    etag_lo: u64,
    flags: u16,
    etag_hex: &str,
    created_ns: u64,
    checksum: Option<(crate::checksum::ChecksumAlgorithm, &str)>,
    sse: Option<&crate::sse::SseAttr>,
    reservation: CapacityReservation,
    acked: bool,
) -> Response<ResponseBody> {
    if let Err(code) = state.commit_unversioned_put(
        b_id,
        bucket,
        key,
        vol_offset,
        payload_len,
        etag_hi,
        etag_lo,
        0,
        flags,
        created_ns,
        old_info,
        crate::events::CommitKind::Put,
        etag_hex,
        acked,
        reservation,
    ) {
        return engine_error_response(code, key);
    }
    let mut b = with_sse_headers(
        Response::builder()
            .status(StatusCode::OK)
            .header(ETAG, quoted_etag_hex_header(etag_hex))
            .header(CONTENT_LENGTH, "0"),
        sse,
    );
    if let Some((alg, val)) = checksum {
        b = b.header(alg.header_name(), val);
    }
    b.body(empty_body()).or_500()
}

/// A write whose needle is whole in the volume was indexed as on success (#184, owner decision
/// 4B): recovery will replay it, so a GET before and after a restart agree. The client is still
/// told the write failed, since a step after it did; S3 reads a 500 as "outcome unknown".
fn after_late_failure(key: &str, late: Option<VolumeError>, answer: Response<ResponseBody>) -> Response<ResponseBody> {
    match late {
        Some(e) => internal_error_response(key, &format!("could not store the object: {:?}", e)),
        None => answer,
    }
}

fn put_ok_response(
    etag_hex: &str,
    version_id: Option<&str>,
    checksum: Option<(crate::checksum::ChecksumAlgorithm, &str)>,
    sse: Option<&crate::sse::SseAttr>,
) -> Response<ResponseBody> {
    let mut b = with_sse_headers(
        Response::builder()
            .status(StatusCode::OK)
            .header(ETAG, quoted_etag_hex_header(etag_hex))
            .header(CONTENT_LENGTH, "0"),
        sse,
    );
    if let Some(v) = version_id {
        b = b.header("x-amz-version-id", v);
    }
    if let Some((alg, val)) = checksum {
        b = b.header(alg.header_name(), val);
    }
    b.body(empty_body()).or_500()
}

pub(crate) fn sse_error_response(
    err: crate::sse::SseHeaderError,
    resource: &str,
    head: bool,
) -> Response<ResponseBody> {
    let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::BAD_REQUEST);
    let body = if head {
        empty_body()
    } else {
        full_body(Bytes::from(s3_error_xml(err.code, err.message, resource, "req-sse")))
    };
    let mut builder = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml");
    if let Some(secs) = err.retry_after_secs {
        builder = builder.header("retry-after", secs.to_string());
    }
    builder.body(body).or_500()
}

pub(crate) fn with_sse_headers(
    mut builder: hyper::http::response::Builder,
    sse: Option<&crate::sse::SseAttr>,
) -> hyper::http::response::Builder {
    if let Some(attr) = sse {
        for (k, v) in attr.response_headers() {
            builder = builder.header(k, v);
        }
    }
    builder
}

pub(crate) fn with_sse_header_pairs(
    mut builder: hyper::http::response::Builder,
    pairs: &[(&'static str, String)],
) -> hyper::http::response::Builder {
    for (k, v) in pairs {
        builder = builder.header(*k, v.as_str());
    }
    builder
}

fn with_expiration(mut resp: Response<ResponseBody>, exp: Option<String>) -> Response<ResponseBody> {
    if resp.status().is_success() {
        if let Some(val) = exp {
            if let Ok(hv) = hyper::header::HeaderValue::from_str(&val) {
                resp.headers_mut().insert("x-amz-expiration", hv);
            }
        }
    }
    resp
}

fn with_expiration_header(
    mut builder: hyper::http::response::Builder,
    exp: Option<&str>,
) -> hyper::http::response::Builder {
    if let Some(val) = exp {
        builder = builder.header("x-amz-expiration", val);
    }
    builder
}

const MAX_USER_METADATA_BYTES: usize = 2048;

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
fn valid_header_str<'a>(val: &'a hyper::header::HeaderValue, key: &str) -> Result<&'a str, Response<ResponseBody>> {
    let bytes = val.as_bytes();
    if bytes.iter().any(|&b| b == b'\r' || b == b'\n') {
        return Err(bad_request("InvalidArgument", "Metadata header value must not contain CR or LF.", key));
    }
    val.to_str()
        .map_err(|_| bad_request("InvalidArgument", "Metadata header value must be valid UTF-8.", key))
}

/// A user metadata value as text: its bytes as UTF-8 when they are UTF-8, else one character
/// per byte (ISO-8859-1). ASCII is unchanged. CR and LF stay refused. botocore sends `\xe9` as
/// UTF-8 (0xC3 0xA9) and reads response headers as ISO-8859-1, so ceph's
/// `test_object_set_get_unicode_metadata` needs `header_bytes` to answer 0xE9.
#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
fn meta_value_text(val: &hyper::header::HeaderValue, key: &str) -> Result<String, Response<ResponseBody>> {
    let bytes = val.as_bytes();
    if bytes.iter().any(|&b| b == b'\r' || b == b'\n') {
        return Err(bad_request("InvalidArgument", "Metadata header value must not contain CR or LF.", key));
    }
    Ok(match std::str::from_utf8(bytes) {
        Ok(text) => text.to_string(),
        Err(_) => bytes.iter().map(|&b| b as char).collect(),
    })
}

/// A metadata value's bytes on the wire: ISO-8859-1 when every character fits (one byte each,
/// how HTTP clients read header bytes), else UTF-8.
fn header_bytes(text: &str) -> hyper::header::HeaderValue {
    let bytes: Vec<u8> = if text.chars().all(|c| (c as u32) <= 0xFF) {
        text.chars().map(|c| c as u32 as u8).collect()
    } else {
        text.as_bytes().to_vec()
    };
    hyper::header::HeaderValue::from_bytes(&bytes).unwrap_or_else(|_| hyper::header::HeaderValue::from_static(""))
}

fn strip_aws_chunked(raw: &str) -> String {
    raw.split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty() && !t.eq_ignore_ascii_case("aws-chunked"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub(crate) fn request_attrs_map(
    headers: &HeaderMap,
    key: &str,
    checksum: Option<(crate::checksum::ChecksumAlgorithm, &str, &str)>,
) -> Result<crate::attrs::Attrs, Response<ResponseBody>> {
    let mut attrs = crate::attrs::Attrs::new();
    if let Some(ct) = headers.get(CONTENT_TYPE) {
        attrs.set(crate::attrs::TAG_CONTENT_TYPE, valid_header_str(ct, key)?.as_bytes());
    }
    if let Some(tag_set) = crate::ops::tagging::parse_tagging_header_from(headers, key)? {
        attrs.set(crate::attrs::TAG_TAGGING, &crate::attrs::encode_tags(&tag_set));
    }
    if let Some((alg, cksum_type, val)) = checksum {
        attrs.set_checksum(alg, cksum_type, val);
    }
    if let Some(ce) = headers.get(CONTENT_ENCODING) {
        let raw_ce = valid_header_str(ce, key)?;
        let stripped = strip_aws_chunked(raw_ce);
        if !stripped.is_empty() {
            attrs.set(crate::attrs::TAG_CONTENT_ENCODING, stripped.as_bytes());
        }
    }
    for (hdr, tag) in [
        (CONTENT_DISPOSITION.as_str(), crate::attrs::TAG_CONTENT_DISPOSITION),
        (CONTENT_LANGUAGE.as_str(), crate::attrs::TAG_CONTENT_LANGUAGE),
        (CACHE_CONTROL.as_str(), crate::attrs::TAG_CACHE_CONTROL),
        (EXPIRES.as_str(), crate::attrs::TAG_EXPIRES),
        ("x-amz-website-redirect-location", crate::attrs::TAG_WEBSITE_REDIRECT),
    ] {
        if let Some(v) = headers.get(hdr) {
            attrs.set(tag, valid_header_str(v, key)?.as_bytes());
        }
    }

    let mut user_meta: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in headers.iter() {
        if let Some(suffix) = name.as_str().strip_prefix("x-amz-meta-") {
            if suffix.is_empty() {
                continue;
            }
            let val = meta_value_text(value, key)?;
            let lower = suffix.to_ascii_lowercase();
            user_meta
                .entry(lower)
                .and_modify(|existing| {
                    existing.push_str(", ");
                    existing.push_str(&val);
                })
                .or_insert(val);
        }
    }
    let total_user_meta: usize = user_meta.iter().map(|(k, v)| k.len() + v.len()).sum();
    if total_user_meta > MAX_USER_METADATA_BYTES {
        return Err(bad_request(
            "MetadataTooLarge",
            "Your metadata headers exceed the maximum allowed metadata size.",
            key,
        ));
    }
    attrs.set_user_meta(user_meta.iter().map(|(k, v)| (k.as_str(), v.as_str())));

    Ok(attrs)
}

fn has_integrity_checksum(headers: &HeaderMap) -> bool {
    headers.contains_key("content-md5")
        || matches!(crate::checksum::requested_checksum(headers), Ok(Some(_)))
        || headers.contains_key("x-amz-sdk-checksum-algorithm")
        || headers
            .get_all("x-amz-trailer")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|s| s.to_ascii_lowercase().contains("x-amz-checksum-"))
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub(super) fn apply_lock_headers_and_default(
    state: &S3ServiceState,
    b_id: u32,
    key: &str,
    headers: &HeaderMap,
    attrs: &mut crate::attrs::Attrs,
    apply_default: bool,
    require_integrity: bool,
) -> Result<(), Response<ResponseBody>> {
    let requested = match crate::object_lock::lock_headers(headers) {
        Ok(r) => r,
        Err(r) => return Err(bad_request(r.code, r.why, key)),
    };
    let bucket_lock = state.bucket_object_lock(b_id);
    let Some(bucket_lock) = bucket_lock else {
        if requested.retention.is_some() || requested.legal_hold.is_some() {
            return Err(bad_request(
                "InvalidRequest",
                "Bucket is missing Object Lock Configuration",
                key,
            ));
        }
        return Ok(());
    };

    let (now_ns, _clock_frozen) = state.sample_clock();
    let now_sec = now_ns / 1_000_000_000;
    let final_retention = if let Some(ref ret) = requested.retention {
        Some(ret.clone())
    } else if apply_default {
        bucket_lock
            .default_retention
            .map(|dr| crate::object_lock::compute_default_retention(dr, now_ns))
    } else {
        None
    };

    if require_integrity
        && (requested.retention.is_some()
            || requested.legal_hold.is_some()
            || (apply_default && bucket_lock.default_retention.is_some()))
        && !has_integrity_checksum(headers)
    {
        return Err(bad_request(
            "InvalidRequest",
            "Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters",
            key,
        ));
    }

    let mut fsm_state = crate::fsm::Lock::default();
    if let Some(ref ret) = final_retention {
        fsm_state = match crate::fsm::lock_step(
            fsm_state,
            crate::fsm::LockEvent::PutRetention {
                mode: ret.mode,
                until: ret.retain_until_epoch,
                bypass_governance: false,
            },
            now_sec,
        ) {
            Ok(next) => next,
            Err(r) => return Err(bad_request(r.code, r.why, key)),
        };
        attrs.set_retention(Some(ret));
    }
    if let Some(on) = requested.legal_hold {
        if let Err(r) = crate::fsm::lock_step(
            fsm_state,
            crate::fsm::LockEvent::PutLegalHold { on },
            now_sec,
        ) {
            return Err(bad_request(r.code, r.why, key));
        }
        attrs.set_legal_hold(on);
    }
    Ok(())
}

pub(super) fn apply_owner_attr(attrs: &mut crate::attrs::Attrs, writer_account: &str, bucket_owner: &str) {
    let eff_bucket = if bucket_owner.is_empty() { crate::iam::ROOT_ACCOUNT } else { bucket_owner };
    let eff_writer = if writer_account.is_empty() { crate::iam::ROOT_ACCOUNT } else { writer_account };
    if eff_writer != eff_bucket {
        attrs.set_owner(eff_writer);
    } else {
        attrs.clear_owner();
    }
}

/// Validates request ACL headers (`x-amz-acl`, `x-amz-grant-*`) against bucket ownership and
/// PublicAccessBlock rules, and writes `TAG_OWNER` and `TAG_ACL` onto `attrs` (#122). Returns the
/// effective object owner account on success.
#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub(super) fn apply_object_ownership_and_acl(
    state: &S3ServiceState,
    b_id: u32,
    key: &str,
    headers: &HeaderMap,
    writer_account: &str,
    bucket_owner: &str,
    iam: Option<&crate::iam::Iam>,
    attrs: &mut crate::attrs::Attrs,
) -> Result<String, Response<ResponseBody>> {
    let cfg = state.bucket_config_reader.load_bucket(b_id);
    let ownership = cfg
        .as_deref()
        .map_or(state.default_bucket_ownership, |c| c.ownership_or(state.default_bucket_ownership));
    let eff_bucket = if bucket_owner.is_empty() { crate::iam::ROOT_ACCOUNT } else { bucket_owner };
    let eff_writer = if writer_account.is_empty() { crate::iam::ROOT_ACCOUNT } else { writer_account };
    let canned_raw = match headers.get("x-amz-acl") {
        None => None,
        Some(v) => match v.to_str() {
            Ok(s) => Some(s),
            Err(_) => return Err(bad_request("InvalidArgument", "Invalid x-amz-acl header value", key)),
        },
    };
    let has_grants = crate::acl::has_grant_headers(headers);
    if ownership == crate::acl::BucketOwnership::BucketOwnerEnforced {
        let unsupported = match canned_raw {
            Some(c) if c.trim() != "bucket-owner-full-control" => true,
            _ => has_grants,
        };
        if unsupported {
            return Err(bad_request(
                "AccessControlListNotSupported",
                "The bucket does not allow ACLs",
                key,
            ));
        }
        apply_owner_attr(attrs, eff_bucket, eff_bucket);
        attrs.remove(crate::attrs::TAG_ACL);
        return Ok(eff_bucket.to_string());
    }

    let canned = match canned_raw {
        Some(c) => match crate::acl::parse_canned_acl(c) {
            Ok(parsed) => Some(parsed),
            Err(r) => return Err(bad_request(r.code, r.why, key)),
        },
        None => None,
    };
    let eff_obj_acct = match ownership {
        crate::acl::BucketOwnership::BucketOwnerEnforced => eff_bucket,
        crate::acl::BucketOwnership::BucketOwnerPreferred
            if canned == Some(crate::acl::CannedAcl::BucketOwnerFullControl) =>
        {
            eff_bucket
        }
        crate::acl::BucketOwnership::BucketOwnerPreferred
        | crate::acl::BucketOwnership::ObjectWriter => eff_writer,
    };
    apply_owner_attr(attrs, eff_obj_acct, eff_bucket);

    let obj_owner = crate::acl::owner_for_account(eff_obj_acct, iam);
    let b_owner = crate::acl::owner_for_account(eff_bucket, iam);
    let acp = match crate::acl::acl_from_headers(headers, &obj_owner, Some(&b_owner), iam) {
        Ok(Some(a)) => Some(a),
        Ok(None) => None,
        Err(r) => return Err(bad_request(r.code, r.why, key)),
    };
    if let Some(acp) = acp {
        let pab = cfg
            .as_deref()
            .map_or(Default::default(), |c| c.public_access_block());
        if pab.block_public_acls && acp.is_public() {
            let xml = s3_error_xml("AccessDenied", "Access Denied", key, "req-pab");
            return Err(Response::builder()
                .status(StatusCode::FORBIDDEN)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        attrs.set_acl_xml(&crate::acl::render_acl_xml(&acp));
    } else {
        attrs.remove(crate::attrs::TAG_ACL);
    }
    Ok(eff_obj_acct.to_string())
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
fn request_attrs_with_checksum(
    headers: &HeaderMap,
    key: &str,
    checksum: Option<(crate::checksum::ChecksumAlgorithm, &str, &str)>,
    writer_account: &str,
    bucket_owner: &str,
) -> Result<Vec<u8>, Response<ResponseBody>> {
    let mut attrs = request_attrs_map(headers, key, checksum)?;
    apply_owner_attr(&mut attrs, writer_account, bucket_owner);
    attrs
        .encode()
        .map_err(|_| bad_request("MetadataTooLarge", "Your metadata headers exceed the maximum allowed metadata size.", key))
}

fn with_tagging_count(b: hyper::http::response::Builder, count: usize) -> hyper::http::response::Builder {
    if count > 0 {
        b.header("x-amz-tagging-count", count.to_string())
    } else {
        b
    }
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
fn request_attrs(headers: &HeaderMap, key: &str) -> Result<Vec<u8>, Response<ResponseBody>> {
    request_attrs_with_checksum(headers, key, None, "", "")
}

pub(crate) fn checksum_mode_enabled(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-checksum-mode")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("ENABLED"))
}

pub(crate) fn with_checksum_headers(
    mut builder: hyper::http::response::Builder,
    attrs: &crate::attrs::Attrs,
    mode_enabled: bool,
) -> hyper::http::response::Builder {
    if mode_enabled {
        if let Some((alg, cksum_type, val)) = attrs.checksum() {
            builder = builder.header(alg.header_name(), val).header("x-amz-checksum-type", cksum_type);
        }
    }
    builder
}

fn with_part_checksum_headers(
    mut builder: hyper::http::response::Builder,
    attrs: &crate::attrs::Attrs,
    part_checksum: Option<&(crate::checksum::ChecksumAlgorithm, String)>,
) -> hyper::http::response::Builder {
    if let Some((alg, val)) = part_checksum {
        let cksum_type = attrs.checksum().map(|(_, ct, _)| ct).unwrap_or("COMPOSITE");
        builder = builder.header(alg.header_name(), val.as_str()).header("x-amz-checksum-type", cksum_type);
    }
    builder
}

#[derive(Default)]
struct ResponseOverrides<'a> {
    content_type: Option<&'a str>,
    content_language: Option<&'a str>,
    expires: Option<&'a str>,
    cache_control: Option<&'a str>,
    content_disposition: Option<&'a str>,
    content_encoding: Option<&'a str>,
}

impl<'a> ResponseOverrides<'a> {
    #[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
    fn from_query(
        query_map: &'a HashMap<String, String>,
        key: &str,
        is_anon_with_auth: bool,
    ) -> Result<Self, Response<ResponseBody>> {
        let ov = Self {
            content_type: query_map.get("response-content-type").map(String::as_str),
            content_language: query_map.get("response-content-language").map(String::as_str),
            expires: query_map.get("response-expires").map(String::as_str),
            cache_control: query_map.get("response-cache-control").map(String::as_str),
            content_disposition: query_map.get("response-content-disposition").map(String::as_str),
            content_encoding: query_map.get("response-content-encoding").map(String::as_str),
        };
        let any = ov.content_type.is_some()
            || ov.content_language.is_some()
            || ov.expires.is_some()
            || ov.cache_control.is_some()
            || ov.content_disposition.is_some()
            || ov.content_encoding.is_some();
        if any && is_anon_with_auth {
            return Err(bad_request(
                "InvalidRequest",
                "Request specific response headers cannot be used for anonymous GET requests.",
                key,
            ));
        }
        for val in [
            ov.content_type,
            ov.content_language,
            ov.expires,
            ov.cache_control,
            ov.content_disposition,
            ov.content_encoding,
        ]
        .into_iter()
        .flatten()
        {
            if val.bytes().any(|b| b == b'\r' || b == b'\n') {
                return Err(bad_request("InvalidArgument", "Response override value must not contain CR or LF.", key));
            }
            // NUL and other control characters pass the check above but are not valid header
            // values: the response builder would fail and the handler panic (#534).
            if hyper::header::HeaderValue::from_str(val).is_err() {
                return Err(bad_request("InvalidArgument", "Response override value is not a valid header value.", key));
            }
        }
        Ok(ov)
    }
}

trait MetadataHeadersExt {
    fn with_object_metadata(self, view: &crate::s3_api::ObjectView, ov: &ResponseOverrides<'_>) -> Self;
}

impl MetadataHeadersExt for hyper::http::response::Builder {
    fn with_object_metadata(mut self, view: &crate::s3_api::ObjectView, ov: &ResponseOverrides<'_>) -> Self {
        self = self.header(CONTENT_TYPE, ov.content_type.unwrap_or_else(|| view.content_type()));
        if let Some(v) = ov.content_encoding.or_else(|| view.attrs.content_encoding()) {
            self = self.header(CONTENT_ENCODING, v);
        }
        if let Some(v) = ov.content_disposition.or_else(|| view.attrs.content_disposition()) {
            self = self.header(CONTENT_DISPOSITION, v);
        }
        if let Some(v) = ov.content_language.or_else(|| view.attrs.content_language()) {
            self = self.header(CONTENT_LANGUAGE, v);
        }
        if let Some(v) = ov.cache_control.or_else(|| view.attrs.cache_control()) {
            self = self.header(CACHE_CONTROL, v);
        }
        if let Some(v) = ov.expires.or_else(|| view.attrs.expires()) {
            self = self.header(EXPIRES, v);
        }
        if let Some(v) = view.attrs.website_redirect() {
            self = self.header("x-amz-website-redirect-location", v);
        }
        for (k, v) in view.attrs.user_meta() {
            self = self.header(format!("x-amz-meta-{}", k), header_bytes(v));
        }
        if let Ok(Some(ret)) = view.attrs.retention() {
            let mode = match ret.mode {
                crate::fsm::RetentionMode::Governance => "GOVERNANCE",
                crate::fsm::RetentionMode::Compliance => "COMPLIANCE",
            };
            self = self
                .header("x-amz-object-lock-mode", mode)
                .header("x-amz-object-lock-retain-until-date", ret.retain_until_date);
        }
        if let Ok(Some(on)) = view.attrs.legal_hold() {
            self = self.header("x-amz-object-lock-legal-hold", if on { "ON" } else { "OFF" });
        }
        self
    }
}

pub(crate) fn null_version_of(m: &crate::meta_index::ObjectMeta) -> crate::versions::Version {
    crate::versions::Version {
        ts: 0,
        modified: m.created_at.saturating_mul(1_000_000),
        null: true,
        marker: false,
        vol_offset: m.vol_offset,
        size: m.size,
        etag_hi: m.etag_hi,
        etag_lo: m.etag_lo,
        part_count: unpack_part_count(m.bucket_flags),
        flags: unpack_flags(m.bucket_flags),
    }
}

pub(crate) fn version_etag(v: &crate::versions::Version) -> String {
    let hex = md5_to_etag_hex(v.etag_hi, v.etag_lo);
    if v.flags & AWAN_FLAG_MULTIPART != 0 {
        format!("\"{}-{}\"", hex, v.part_count)
    } else {
        format!("\"{}\"", hex)
    }
}

pub(crate) fn no_such_version(key: &str, head: bool) -> Response<ResponseBody> {
    let body = if head {
        empty_body()
    } else {
        let xml = s3_error_xml("NoSuchVersion", "The specified version does not exist.", key, "req-version");
        full_body(Bytes::from(xml))
    };
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(CONTENT_TYPE, "application/xml")
        .body(body)
        .or_500()
}

#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub(crate) fn finish_version_put(
    state: &S3ServiceState,
    b_id: u32,
    key: &str,
    ts: u64,
    flags: u16,
    vol_offset: u64,
    size: u64,
    etag_hi: u64,
    etag_lo: u64,
    part_count: u16,
    reservation: CapacityReservation,
    kind: crate::events::CommitKind,
    etag: &str,
    acked: bool,
) -> Result<String, Response<ResponseBody>> {
    let v = crate::versions::Version {
        ts,
        modified: ts,
        null: flags & crate::meta_index::FLAG_NULL_ID != 0,
        marker: false,
        vol_offset,
        size,
        etag_hi,
        etag_lo,
        part_count,
        flags,
    };
    let ev_spec = crate::s3_api::VersionCommitEventSpec {
        time: ts,
        version: Some(v.id_string()),
        kind,
        size,
        etag: etag.to_string(),
        acked,
    };
    match state.record_version_commit(b_id, key, crate::versions::Event::Put(v), Some(reservation), Some(ev_spec)) {
        Ok(()) => Ok(v.id_string()),
        Err(code) => Err(engine_error_response(code, key)),
    }
}

pub(crate) fn find_version(state: &S3ServiceState, b_id: u32, key: &str, id: Option<u64>) -> Option<crate::versions::Version> {
    let row = state.engine.read().get_object(b_id, key.as_bytes()).ok().map(|m| null_version_of(&m));
    let vs = state.versions.read();
    match id {
        None => vs.current(b_id, key),
        Some(i) if vs.has(b_id, key) => vs.find(b_id, key, i),
        Some(0) => row,
        Some(_) => None,
    }
}

pub(crate) fn last_modified_secs_from_ms(ms: u64) -> u64 {
    if ms == 0 {
        DEFAULT_LAST_MODIFIED_SECS
    } else {
        ms / 1000
    }
}

pub(crate) fn last_modified_secs_from_ns(ns: u64) -> u64 {
    if ns == 0 {
        DEFAULT_LAST_MODIFIED_SECS
    } else {
        ns / 1_000_000_000
    }
}

fn format_object_etag_buf(etag_hi: u64, etag_lo: u64, is_multipart: bool, part_count: u16) -> ([u8; 40], usize) {
    let hex = crate::s3_api::md5_to_etag_hex_buf(etag_hi, etag_lo);
    let mut buf = [0u8; 40];
    buf[0] = b'"';
    buf[1..33].copy_from_slice(&hex);
    let mut pos = 33;
    if is_multipart {
        buf[pos] = b'-';
        pos += 1;
        let mut n = part_count;
        let mut digits = [0u8; 5];
        let mut dlen = 0;
        loop {
            digits[dlen] = b'0' + (n % 10) as u8;
            dlen += 1;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        for i in (0..dlen).rev() {
            buf[pos] = digits[i];
            pos += 1;
        }
    }
    buf[pos] = b'"';
    pos += 1;
    (buf, pos)
}

// The buffer holds only `"`, hex digits, `-` and decimal digits, all valid header bytes (#534).
#[allow(clippy::expect_used)]
fn etag_header_value(etag_hi: u64, etag_lo: u64, is_multipart: bool, part_count: u16) -> hyper::header::HeaderValue {
    let (buf, len) = format_object_etag_buf(etag_hi, etag_lo, is_multipart, part_count);
    hyper::header::HeaderValue::from_bytes(&buf[..len]).expect("etag is valid HeaderValue")
}

// `etag_hex` is hex the server computed; quoted, it is always a valid header value (#534).
#[allow(clippy::expect_used)]
fn quoted_etag_hex_header(etag_hex: &str) -> hyper::header::HeaderValue {
    let b = etag_hex.as_bytes();
    if b.len() <= 64 {
        let mut buf = [0u8; 66];
        buf[0] = b'"';
        buf[1..1 + b.len()].copy_from_slice(b);
        buf[1 + b.len()] = b'"';
        if let Ok(v) = hyper::header::HeaderValue::from_bytes(&buf[..2 + b.len()]) {
            return v;
        }
    }
    hyper::header::HeaderValue::try_from(format!("\"{}\"", etag_hex)).expect("etag header")
}

// Only ASCII digits go into the buffer, all valid header bytes (#534).
#[allow(clippy::expect_used)]
fn u64_header_value(mut v: u64) -> hyper::header::HeaderValue {
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    loop {
        pos -= 1;
        buf[pos] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    hyper::header::HeaderValue::from_bytes(&buf[pos..]).expect("digits are valid HeaderValue")
}

// An IMF-fixdate is ASCII letters, digits, spaces, `,` and `:`, all valid header bytes (#534).
#[allow(clippy::expect_used)]
fn http_date_ms_header_value(ms: u64) -> hyper::header::HeaderValue {
    match crate::clock::format_http_date_ms_buf(ms) {
        Some(buf) => hyper::header::HeaderValue::from_bytes(&buf).expect("HTTP date is valid HeaderValue"),
        None => hyper::header::HeaderValue::from_static(""),
    }
}

pub(crate) fn format_object_etag(etag_hi: u64, etag_lo: u64, is_multipart: bool, part_count: u16) -> String {
    let (buf, len) = format_object_etag_buf(etag_hi, etag_lo, is_multipart, part_count);
    // The buffer is ASCII, so the lossy conversion never replaces a byte (#534).
    String::from_utf8_lossy(&buf[..len]).into_owned()
}

pub(crate) fn live_object_facts(state: &S3ServiceState, b_id: u32, key: &str) -> Option<ObjectFacts> {
    let vs = state.versions.read();
    if vs.has(b_id, key) {
        let v = vs.current(b_id, key)?;
        if v.marker {
            return None;
        }
        return Some(ObjectFacts {
            etag: version_etag(&v),
            last_modified_secs: last_modified_secs_from_ns(v.modified),
        });
    }
    drop(vs);
    let m = state.engine.read().get_object(b_id, key.as_bytes()).ok()?;
    let flags = unpack_flags(m.bucket_flags);
    let is_mp = flags & AWAN_FLAG_MULTIPART != 0;
    Some(ObjectFacts {
        etag: format_object_etag(m.etag_hi, m.etag_lo, is_mp, unpack_part_count(m.bucket_flags)),
        last_modified_secs: last_modified_secs_from_ms(m.created_at),
    })
}

pub(crate) fn check_write_precondition(
    state: &S3ServiceState,
    b_id: u32,
    key: &str,
    headers: &HeaderMap,
) -> Option<Response<ResponseBody>> {
    let current = live_object_facts(state, b_id, key);
    match write_precondition(headers, current.as_ref()) {
        WritePreconditionOutcome::Proceed => None,
        WritePreconditionOutcome::PreconditionFailed => Some(precondition_failure_response(
            PreconditionOutcome::PreconditionFailed,
            current.as_ref(),
            key,
            false,
        )),
        WritePreconditionOutcome::NoSuchKey => {
            let xml = s3_error_xml("NoSuchKey", "The specified key does not exist.", key, "req-precond");
            Some(
                Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500(),
            )
        }
    }
}

pub(super) fn precondition_failure_response(
    outcome: PreconditionOutcome,
    facts: Option<&ObjectFacts>,
    key: &str,
    is_head: bool,
) -> Response<ResponseBody> {
    match outcome {
        PreconditionOutcome::Proceed => unreachable!("precondition_failure_response called with Proceed"),
        PreconditionOutcome::NotModified => {
            let mut b = Response::builder().status(StatusCode::NOT_MODIFIED).header(CONTENT_LENGTH, "0");
            if let Some(f) = facts {
                b = b.header(ETAG, &f.etag).header(LAST_MODIFIED, format_http_date(f.last_modified_secs));
            }
            b.body(empty_body()).or_500()
        }
        PreconditionOutcome::PreconditionFailed => {
            let mut b = Response::builder().status(StatusCode::PRECONDITION_FAILED);
            if let Some(f) = facts {
                b = b.header(ETAG, &f.etag).header(LAST_MODIFIED, format_http_date(f.last_modified_secs));
            }
            if is_head {
                b.header(CONTENT_LENGTH, "0").body(empty_body()).or_500()
            } else {
                let xml = s3_error_xml(
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                    key,
                    "req-precond",
                );
                b.header(CONTENT_TYPE, "application/xml").body(full_body(Bytes::from(xml))).or_500()
            }
        }
    }
}

/// Maps a `version_stamp` (`Option<(u16, u64)>`) to the `EcObjectRecord.version_id` key (#862).
pub(crate) fn ec_version_id_for_stamp(stamp: Option<(u16, u64)>) -> Option<String> {
    match stamp {
        None => None,
        Some((extra, _)) if extra & crate::meta_index::FLAG_NULL_ID != 0 => Some("null".to_string()),
        Some((_, ts)) => Some(crate::versions::id_string(ts)),
    }
}

fn internal_error_maybe_head(key: &str, detail: &str, head: bool) -> Response<ResponseBody> {
    if head {
        Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500()
    } else {
        internal_error_response(key, detail)
    }
}

/// Returns the committed `version_id` (`u64`) for `TAG_SSE v3` / `AWE2` AAD binding:
/// `0` for unversioned objects and `Suspended` (`FLAG_NULL_ID`) null versions, or `ts`
/// for `Enabled` versioned objects (matching `Version::id()` at read and replay time; #881).
pub(crate) fn effective_version_id_for_stamp(stamp: Option<(u16, u64)>) -> u64 {
    match stamp {
        Some((extra, ts)) if extra & crate::meta_index::FLAG_NULL_ID == 0 => ts,
        _ => 0,
    }
}

#[allow(clippy::too_many_arguments)]
async fn version_get_response(
    state: &S3ServiceState,
    b_id: u32,
    bucket: &str,
    key: &str,
    vid: Option<&str>,
    head: bool,
    range: Option<&str>,
    part_num: Option<u32>,
    headers: &HeaderMap,
    overrides: &ResponseOverrides<'_>,
    allow_sendfile: bool,
) -> Response<ResponseBody> {
    #[cfg(not(target_os = "linux"))]
    let _ = allow_sendfile;
    let read_sse = match crate::sse::parse_read_sse_headers(headers) {
        Ok(s) => s,
        Err(e) => return sse_error_response(e, key, head),
    };
    let id = match vid {
        Some(s) => match crate::versions::parse_id(s) {
            Some(i) => Some(i),
            None => return no_such_version(key, head),
        },
        None => None,
    };
    let v = find_version(state, b_id, key, id);
    let Some(v) = v else {
        if precondition(headers, None, false) == PreconditionOutcome::PreconditionFailed {
            return precondition_failure_response(PreconditionOutcome::PreconditionFailed, None, key, head);
        }
        if id.is_some() {
            return no_such_version(key, head);
        }
        let body = if head {
            empty_body()
        } else {
            let xml = s3_error_xml("NoSuchKey", "The specified key does not exist.", key, "req-get-obj");
            full_body(Bytes::from(xml))
        };
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "application/xml")
            .header("x-amz-delete-marker", "false")
            .body(body)
            .or_500();
    };
    if v.marker {
        if precondition(headers, None, false) == PreconditionOutcome::PreconditionFailed {
            return precondition_failure_response(PreconditionOutcome::PreconditionFailed, None, key, head);
        }
        let (status, code, msg) = if id.is_some() {
            (StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "The specified method is not allowed against a delete marker.")
        } else {
            (StatusCode::NOT_FOUND, "NoSuchKey", "The specified key does not exist.")
        };
        let body = if head {
            empty_body()
        } else {
            full_body(Bytes::from(s3_error_xml(code, msg, key, "req-get-obj")))
        };
        return Response::builder()
            .status(status)
            .header(CONTENT_TYPE, "application/xml")
            .header("x-amz-delete-marker", "true")
            .header("x-amz-version-id", v.id_string())
            .body(body)
            .or_500();
    }
    let etag_val = version_etag(&v);
    let lm_secs = last_modified_secs_from_ns(v.modified);
    let facts = ObjectFacts {
        etag: etag_val.clone(),
        last_modified_secs: lm_secs,
    };
    let view = match state.object_view_for(b_id, key, v.id(), v.vol_offset, v.flags) {
        Ok(view) => view,
        Err(e) => {
            return internal_error_maybe_head(
                key,
                &format!("could not read the version's attributes: {:?}", e),
                head,
            );
        }
    };
    let stored_sse = match view.attrs.sse() {
        Ok(s) => s,
        Err(e) => {
            return internal_error_maybe_head(
                key,
                &format!("could not read encryption metadata: {:?}", e),
                head,
            );
        }
    };
    let obj_ctx = crate::sse::SseObjectContext::new(b_id, key, v.id());
    let kms_provider = state.kms_provider();
    let sse_dek = match crate::kms::authorize_read_sse_async(
        stored_sse.as_ref(),
        read_sse.as_ref(),
        state.sse_master_key.as_deref(),
        kms_provider.as_ref(),
        &state.kms_metrics,
        &obj_ctx,
        head,
    )
    .await
    {
        Ok(d) => d,
        Err(e) => return sse_error_response(e, key, head),
    };
    let mp_part_extents = if let Some(pn) = part_num {
        if v.flags & AWAN_FLAG_MULTIPART != 0 {
            let extents = match state
                .manifest_extents(b_id, v.vol_offset)
                .or_else(|| state.multipart.get_completed_extents(b_id, key))
            {
                Some(e) => e,
                None => {
                    return internal_error_maybe_head(
                        key,
                        "the multipart object's part list is missing",
                        head,
                    );
                }
            };
            let parts_count = extents.len();
            if pn < 1 || (pn as usize) > parts_count {
                let body = if head {
                    empty_body()
                } else {
                    full_body(Bytes::from(s3_error_xml("InvalidPart", "The requested part number is not valid.", key, "req-get-part")))
                };
                return Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(body)
                    .or_500();
            }
            Some(extents)
        } else if pn > 1 {
            let body = if head {
                empty_body()
            } else {
                full_body(Bytes::from(s3_error_xml("InvalidPart", "The requested part number is not valid.", key, "req-get-part")))
            };
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(body)
                .or_500();
        } else {
            None
        }
    } else {
        None
    };
    match precondition(headers, Some(&facts), false) {
        PreconditionOutcome::Proceed => {}
        outcome => return precondition_failure_response(outcome, Some(&facts), key, head),
    }
    // RFC 9110 §13.1.5: If-Range mismatch suppresses Range so clients get 200 OK full current
    // bytes instead of silently splicing bytes from a newer generation.
    let range = if crate::precondition::if_range_matches(headers, &facts) {
        range
    } else {
        None
    };
    let is_current = id.is_none() || state.versions.read().current(b_id, key).is_some_and(|c| c.id() == v.id());
    let exp_hdr = if is_current {
        crate::lifecycle::expiration_header_for_attrs(state, b_id, key, v.size, &view.attrs, v.modified)
    } else {
        None
    };
    let resp = (|| -> Response<ResponseBody> {
    if let (Some(pn), Some(extents)) = (part_num, mp_part_extents) {
        let parts_count = extents.len();
        let ext = &extents[(pn - 1) as usize];
        let actual_pn = crate::sse::part_number_from_staged_path(ext.staged_path.as_deref(), pn);
        let body = if head {
            empty_body()
        } else if let Some(dek) = sse_dek {
            let Some(sse_attr) = stored_sse.as_ref() else {
                return internal_error_maybe_head(key, "a data key was resolved for an object without SSE", head);
            };
            if v.size > VERIFY_WHILE_SENDING_MIN {
                match state.encrypted_part_body(
                    b_id,
                    key,
                    v.id(),
                    format!("{}/{} part {}", bucket, key, pn),
                    ext,
                    actual_pn,
                    sse_attr,
                    dek,
                ) {
                    Ok(b) => b.boxed(),
                    Err(e) => return internal_error_response(key, &format!("could not read a part: {:?}", e)),
                }
            } else {
                match state.read_encrypted_part_bytes(b_id, key, v.id(), ext, actual_pn, sse_attr, &dek) {
                    Ok(b) => full_body(b),
                    Err(e) => return internal_error_response(key, &format!("could not read a part: {:?}", e)),
                }
            }
        } else if v.size > VERIFY_WHILE_SENDING_MIN {
            match state.multipart_body(
                b_id,
                format!("{}/{} part {}", bucket, key, pn),
                &extents,
                ext.cumulative_end - ext.part_size,
                ext.part_size,
                true,
            ) {
                Ok(b) => b.boxed(),
                Err(e) => return internal_error_response(key, &format!("could not read a part: {:?}", e)),
            }
        } else {
            let b = match state.part_bytes(b_id, ext) {
                Ok(b) => b,
                Err(e) => return internal_error_response(key, &format!("could not read a part: {:?}", e)),
            };
            full_body(b.slice(..(ext.part_size as usize).min(b.len())))
        };
        return with_sse_headers(
            with_part_checksum_headers(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, view.content_type())
                    .header(ETAG, etag_val)
                    .header(ACCEPT_RANGES, "bytes")
                    .header("x-amz-mp-parts-count", parts_count.to_string())
                    .header("x-amz-version-id", v.id_string())
                    .header(CONTENT_LENGTH, ext.part_size.to_string())
                    .header(LAST_MODIFIED, crate::clock::format_http_date(v.modified)),
                &view.attrs,
                ext.checksum.as_ref(),
            ),
            stored_sse.as_ref(),
        )
        .body(body)
        .or_500();
    }
    let tag_count = view.attrs.tag_count();
    let cksum_mode = checksum_mode_enabled(headers);
    let is_compressed = v.flags & crate::meta_index::FLAG_COMPRESSED != 0;
    let is_multipart = v.flags & AWAN_FLAG_MULTIPART != 0;
    let builder = with_sse_headers(
        with_tagging_count(
            Response::builder()
                .with_object_metadata(&view, overrides)
                .header(ETAG, etag_val)
                .header(ACCEPT_RANGES, "bytes")
                .header("x-amz-version-id", v.id_string())
                .header(LAST_MODIFIED, crate::clock::format_http_date(v.modified)),
            tag_count,
        ),
        stored_sse.as_ref(),
    );
    if let Some(dek) = sse_dek {
        let Some(sse_attr) = stored_sse.as_ref() else {
            return internal_error_maybe_head(key, "a data key was resolved for an object without SSE", head);
        };
        let what = format!("{}/{}", bucket, key);
        if let Some(h) = range {
            match parse_range_header(h, v.size) {
                Ok(Some(r)) => {
                    let len = r.end - r.start + 1;
                    let body = if head {
                        empty_body()
                    } else if v.size > VERIFY_WHILE_SENDING_MIN || len > VERIFY_WHILE_SENDING_MIN {
                        let b_res = if is_multipart {
                            match state
                                .manifest_extents(b_id, v.vol_offset)
                                .or_else(|| state.multipart.get_completed_extents(b_id, key))
                            {
                                Some(extents) => state.encrypted_multipart_body(
                                    b_id,
                                    key,
                                    v.id(),
                                    what,
                                    &extents,
                                    sse_attr,
                                    dek,
                                    r.start,
                                    len,
                                ),
                                None => return internal_error_response(key, "the multipart object's part list is missing"),
                            }
                        } else {
                            state.encrypted_single_body(b_id, key, v.id(), what, v.vol_offset, sse_attr, dek, r.start, len)
                        };
                        match b_res {
                            Ok(b) => b.boxed(),
                            Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
                        }
                    } else {
                        match state.read_encrypted_object_range(b_id, key, v.id(), v.vol_offset, v.flags, sse_attr, &dek, r.start, len) {
                            Ok(b) => full_body(b),
                            Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
                        }
                    };
                    return builder
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(CONTENT_RANGE, format!("bytes {}-{}/{}", r.start, r.end, v.size))
                        .header(CONTENT_LENGTH, len.to_string())
                        .body(body)
                        .or_500();
                }
                Err(()) => {
                    let body = if head {
                        empty_body()
                    } else {
                        full_body(Bytes::from(s3_error_xml(
                            "InvalidRange",
                            "The requested range cannot be satisfied.",
                            key,
                            "req-range-err",
                        )))
                    };
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(CONTENT_TYPE, "application/xml")
                        .header(CONTENT_RANGE, format!("bytes */{}", v.size))
                        .body(body)
                        .or_500();
                }
                Ok(None) => {}
            }
        }
        let body = if head {
            empty_body()
        } else if v.size > VERIFY_WHILE_SENDING_MIN {
            let b_res = if is_multipart {
                match state
                    .manifest_extents(b_id, v.vol_offset)
                    .or_else(|| state.multipart.get_completed_extents(b_id, key))
                {
                    Some(extents) => state.encrypted_multipart_body(
                        b_id,
                        key,
                        v.id(),
                        what,
                        &extents,
                        sse_attr,
                        dek,
                        0,
                        v.size,
                    ),
                    None => return internal_error_response(key, "the multipart object's part list is missing"),
                }
            } else {
                state.encrypted_single_body(b_id, key, v.id(), what, v.vol_offset, sse_attr, dek, 0, v.size)
            };
            match b_res {
                Ok(b) => b.boxed(),
                Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
            }
        } else {
            match state.read_encrypted_object_bytes(b_id, key, v.id(), v.vol_offset, v.size, v.flags, sse_attr, &dek) {
                Ok(b) => full_body(b),
                Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
            }
        };
        return with_checksum_headers(builder, &view.attrs, cksum_mode)
            .status(StatusCode::OK)
            .header(CONTENT_LENGTH, v.size.to_string())
            .body(body)
            .or_500();
    }
    if !head && !is_compressed {
        if let Some(ref pool) = state.pool {
            let vid_s = v.id_string();
            if let Some(rec) = pool.get_ec_record_version(b_id, key, Some(&vid_s)) {
                if rec.vol_offset == v.vol_offset || state.volume_for(v.vol_offset).is_err() {
                    if let Some(h) = range {
                        match parse_range_header(h, v.size) {
                            Ok(Some(r)) => {
                                let len = r.end - r.start + 1;
                                let body = match state.ec_range_body(
                                    pool,
                                    b_id,
                                    key,
                                    Some(&vid_s),
                                    r.start,
                                    len,
                                ) {
                                    Ok(Some(b)) => b,
                                    Ok(None) => {
                                        return crate::s3_api::service_unavailable_response(
                                            key,
                                            "erasure-coded object metadata missing",
                                        )
                                    }
                                    Err(e) => {
                                        return crate::s3_api::service_unavailable_response(
                                            key,
                                            &format!("could not reconstruct erasure-coded range: {}", e),
                                        )
                                    }
                                };
                                return builder
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(CONTENT_RANGE, format!("bytes {}-{}/{}", r.start, r.end, v.size))
                                    .header(CONTENT_LENGTH, len.to_string())
                                    .body(body)
                                    .or_500();
                            }
                            Err(()) => {
                                return Response::builder()
                                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                    .header(CONTENT_TYPE, "application/xml")
                                    .header(CONTENT_RANGE, format!("bytes */{}", v.size))
                                    .body(full_body(Bytes::from(s3_error_xml(
                                        "InvalidRange",
                                        "The requested range cannot be satisfied.",
                                        key,
                                        "req-range-err",
                                    ))))
                                    .or_500();
                            }
                            Ok(None) => {}
                        }
                    }
                    let body = match state.ec_range_body(pool, b_id, key, Some(&vid_s), 0, v.size) {
                        Ok(Some(b)) => b,
                        Ok(None) => {
                            return crate::s3_api::service_unavailable_response(
                                key,
                                "erasure-coded object metadata missing",
                            )
                        }
                        Err(e) => {
                            return crate::s3_api::service_unavailable_response(
                                key,
                                &format!("could not reconstruct erasure-coded object: {}", e),
                            )
                        }
                    };
                    return with_checksum_headers(builder, &view.attrs, cksum_mode)
                        .status(StatusCode::OK)
                        .header(CONTENT_LENGTH, v.size.to_string())
                        .body(body)
                        .or_500();
                }
            }
        }
    }
    #[cfg(target_os = "linux")]
    if allow_sendfile && !head && !is_compressed && stored_sse.is_none() && v.size > VERIFY_WHILE_SENDING_MIN {
        let what = format!("{}/{}", bucket, key);
        if let Some(h) = range {
            match parse_range_header(h, v.size) {
                Ok(Some(r)) => {
                    let len = r.end - r.start + 1;
                    let spec_res = if is_multipart {
                        match state
                            .manifest_extents(b_id, v.vol_offset)
                            .or_else(|| state.multipart.get_completed_extents(b_id, key))
                        {
                            Some(extents) => state.try_multipart_sendfile_spec(b_id, &what, &extents, r.start, len, true),
                            None => return internal_error_response(key, "the multipart object's part list is missing"),
                        }
                    } else {
                        state.try_sendfile_spec(b_id, &what, v.vol_offset, v.size, r.start, len, true)
                    };
                    match spec_res {
                        Ok(Some(spec)) => {
                            let mut resp = builder
                                .status(StatusCode::PARTIAL_CONTENT)
                                .header(CONTENT_RANGE, format!("bytes {}-{}/{}", r.start, r.end, v.size))
                                .header(CONTENT_LENGTH, len.to_string())
                                .body(empty_body())
                                .or_500();
                            resp.extensions_mut().insert(spec);
                            return resp;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            return internal_error_response(key, &format!("could not read the version: {:?}", e));
                        }
                    }
                }
                Err(()) => {
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(CONTENT_TYPE, "application/xml")
                        .header(CONTENT_RANGE, format!("bytes */{}", v.size))
                        .body(full_body(Bytes::from(s3_error_xml(
                            "InvalidRange",
                            "The requested range cannot be satisfied.",
                            key,
                            "req-range-err",
                        ))))
                        .or_500();
                }
                Ok(None) => {}
            }
        } else {
            let spec_res = if is_multipart {
                match state
                    .manifest_extents(b_id, v.vol_offset)
                    .or_else(|| state.multipart.get_completed_extents(b_id, key))
                {
                    Some(extents) => state.try_multipart_sendfile_spec(b_id, &what, &extents, 0, v.size, false),
                    None => return internal_error_response(key, "the multipart object's part list is missing"),
                }
            } else {
                state.try_sendfile_spec(b_id, &what, v.vol_offset, v.size, 0, v.size, false)
            };
            match spec_res {
                Ok(Some(spec)) => {
                    let mut resp = with_checksum_headers(builder, &view.attrs, cksum_mode)
                        .status(StatusCode::OK)
                        .header(CONTENT_LENGTH, v.size.to_string())
                        .body(empty_body())
                        .or_500();
                    resp.extensions_mut().insert(spec);
                    return resp;
                }
                Ok(None) => {}
                Err(e) => {
                    return internal_error_response(key, &format!("could not read the version: {:?}", e));
                }
            }
        }
    }
    if !head && !is_compressed && v.size > VERIFY_WHILE_SENDING_MIN {
        let what = format!("{}/{}", bucket, key);
        if let Some(h) = range {
            match parse_range_header(h, v.size) {
                Ok(Some(r)) => {
                    let len = r.end - r.start + 1;
                    let body = if is_multipart {
                        match state
                            .manifest_extents(b_id, v.vol_offset)
                            .or_else(|| state.multipart.get_completed_extents(b_id, key))
                        {
                            Some(extents) => state.multipart_body(b_id, what, &extents, r.start, len, false),
                            None => return internal_error_response(key, "the multipart object's part list is missing"),
                        }
                    } else {
                        state.large_payload_body(b_id, what, v.vol_offset, v.size, r.start, len, false)
                    };
                    let body = match body {
                        Ok(b) => b,
                        Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
                    };
                    return builder
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(CONTENT_RANGE, format!("bytes {}-{}/{}", r.start, r.end, v.size))
                        .header(CONTENT_LENGTH, len.to_string())
                        .body(body.boxed())
                        .or_500();
                }
                Err(()) => {
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(CONTENT_TYPE, "application/xml")
                        .header(CONTENT_RANGE, format!("bytes */{}", v.size))
                        .body(full_body(Bytes::from(s3_error_xml(
                            "InvalidRange",
                            "The requested range cannot be satisfied.",
                            key,
                            "req-range-err",
                        ))))
                        .or_500();
                }
                Ok(None) => {}
            }
        }
        let body = if is_multipart {
            match state
                .manifest_extents(b_id, v.vol_offset)
                .or_else(|| state.multipart.get_completed_extents(b_id, key))
            {
                Some(extents) => state.multipart_body(b_id, what, &extents, 0, v.size, true),
                None => return internal_error_response(key, "the multipart object's part list is missing"),
            }
        } else {
            state.large_payload_body(b_id, what, v.vol_offset, v.size, 0, v.size, true)
        };
        let body = match body {
            Ok(b) => b,
            Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
        };
        return with_checksum_headers(builder, &view.attrs, cksum_mode)
            .status(StatusCode::OK)
            .header(CONTENT_LENGTH, v.size.to_string())
            .body(body.boxed())
            .or_500();
    }
    let bytes = if head {
        Bytes::new()
    } else {
        match state.read_version_bytes(b_id, key, &v) {
            Ok(b) => b,
            Err(e) => return internal_error_response(key, &format!("could not read the version: {:?}", e)),
        }
    };
    if let Some(h) = range {
        match parse_range_header(h, v.size) {
            Ok(Some(r)) => {
                let body = if head {
                    empty_body()
                } else {
                    full_body(bytes.slice(r.start as usize..(r.end + 1) as usize))
                };
                return builder
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(CONTENT_RANGE, format!("bytes {}-{}/{}", r.start, r.end, v.size))
                    .header(CONTENT_LENGTH, (r.end - r.start + 1).to_string())
                    .body(body)
                    .or_500();
            }
            Err(()) => {
                let body = if head {
                    empty_body()
                } else {
                    full_body(Bytes::from(s3_error_xml(
                        "InvalidRange",
                        "The requested range cannot be satisfied.",
                        key,
                        "req-range-err",
                    )))
                };
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(CONTENT_RANGE, format!("bytes */{}", v.size))
                    .body(body)
                    .or_500();
            }
            Ok(None) => {}
        }
    }
    let body = if head { empty_body() } else { full_body(bytes) };
    with_checksum_headers(builder, &view.attrs, cksum_mode)
        .status(StatusCode::OK)
        .header(CONTENT_LENGTH, v.size.to_string())
        .body(body)
        .or_500()
    })();
    with_expiration(resp, exp_hdr)
}

#[allow(clippy::too_many_arguments)]
pub async fn copy_object(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    writer_account: &str,
    bucket_owner: &str,
    iam: Option<&crate::iam::Iam>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let dst_sse_req = match crate::sse::parse_write_sse_request(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let src_sse_key = match crate::sse::parse_copy_source_sse_c(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    // `classify` picks CopyObject only when the header is present.
    let Some(copy_source) = headers.get("x-amz-copy-source") else {
        return Ok(internal_error_response(key, "CopyObject reached its handler without x-amz-copy-source"));
    };
    let copy_source_raw = copy_source.to_str().unwrap_or("");
    let (copy_path, copy_query) = copy_source_raw.split_once('?').unwrap_or((copy_source_raw, ""));
    let src_vid: Option<String> = copy_query
        .split('&')
        .find_map(|kv| kv.strip_prefix("versionId="))
        .map(percent_decode_path);
    let copy_src_owned = percent_decode_path(copy_path);
    let copy_src_str = copy_src_owned.trim_start_matches('/');
    let (src_bucket, src_key) = match copy_src_str.split_once('/') {
        Some((b, k)) => (b, k),
        None => {
            let xml = s3_error_xml("InvalidArgument", "Invalid copy source", copy_src_str, "req-cp");
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    };

    let (src_b_id, src_meta) = {
        let engine = state.engine.read();
        let src_b_id = match engine.lookup_bucket(src_bucket) {
            Ok(id) => id,
            Err(_) => {
                let xml = s3_error_xml("NoSuchBucket", "Source bucket does not exist", src_bucket, "req-cp");
                return Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
        };
        let src_meta = if src_vid.is_some() {
            None
        } else {
            match engine.get_object(src_b_id, src_key.as_bytes()) {
                Ok(m) => Some(m),
                Err(crate::meta_index::ERR_SPILL) => {
                    return Ok(internal_error_response(
                        src_key,
                        "Metadata index read failed while locating copy source.",
                    ));
                }
                Err(_) => {
                    let xml = s3_error_xml("NoSuchKey", "Source object does not exist", src_key, "req-cp");
                    return Ok(Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .header(CONTENT_TYPE, "application/xml")
                        .body(full_body(Bytes::from(xml)))
                        .or_500());
                }
            }
        };
        (src_b_id, src_meta)
    };

    let src_view: Result<crate::attrs::Attrs, VolumeError>;
    let (src_vol_offset, src_flags, src_size, src_etag_hi, src_etag_lo, src_version_id, copied_vid, version_opt, src_facts) = match (&src_vid, &src_meta) {
        (Some(vid), _) => {
            let Some(id) = crate::versions::parse_id(vid) else {
                return Ok(no_such_version(src_key, false));
            };
            let Some(v) = find_version(&state, src_b_id, src_key, Some(id)) else {
                return Ok(no_such_version(src_key, false));
            };
            if v.marker {
                let xml = s3_error_xml(
                    "InvalidRequest",
                    "The source of a copy request may not specifically refer to a delete marker by version id.",
                    src_key,
                    "req-cp",
                );
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
            let src_facts = ObjectFacts {
                etag: version_etag(&v),
                last_modified_secs: last_modified_secs_from_ns(v.modified),
            };
            src_view = state
                .object_view_for(src_b_id, src_key, v.id(), v.vol_offset, v.flags)
                .map(|view| view.attrs);
            let vid_s = v.id_string();
            (v.vol_offset, v.flags, v.size, v.etag_hi, v.etag_lo, v.id(), Some(vid_s), Some(v), src_facts)
        }
        (None, Some(m)) => {
            let flags = unpack_flags(m.bucket_flags);
            let is_mp = flags & AWAN_FLAG_MULTIPART != 0;
            let src_facts = ObjectFacts {
                etag: format_object_etag(m.etag_hi, m.etag_lo, is_mp, unpack_part_count(m.bucket_flags)),
                last_modified_secs: last_modified_secs_from_ms(m.created_at),
            };
            let target_vid = state
                .versions
                .read()
                .current(src_b_id, src_key)
                .map_or(0, |v| v.id());
            src_view = state
                .object_view_for(src_b_id, src_key, target_vid, m.vol_offset, flags)
                .map(|view| view.attrs);
            (m.vol_offset, flags, m.size, m.etag_hi, m.etag_lo, target_vid, None, None, src_facts)
        }
        (None, None) => unreachable!("src_meta is read whenever no version is named"),
    };
    let src_attrs = match src_view {
        Ok(a) => a,
        Err(e) => return Ok(internal_error_response(key, &format!("could not read the copy source's attributes: {:?}", e))),
    };
    let src_sse = match src_attrs.sse() {
        Ok(s) => s,
        Err(e) => return Ok(internal_error_response(key, &format!("could not read source encryption metadata: {:?}", e))),
    };
    let src_ctx = crate::sse::SseObjectContext::new(src_b_id, src_key, src_version_id);
    let kms_provider = state.kms_provider();
    let src_dek = match crate::kms::authorize_read_sse_async(
        src_sse.as_ref(),
        src_sse_key.as_ref(),
        state.sse_master_key.as_deref(),
        kms_provider.as_ref(),
        &state.kms_metrics,
        &src_ctx,
        false,
    )
    .await
    {
        Ok(d) => d,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    if precondition(headers, Some(&src_facts), true) != PreconditionOutcome::Proceed {
        return Ok(precondition_failure_response(PreconditionOutcome::PreconditionFailed, None, key, false));
    }
    let replace = match headers.get("x-amz-metadata-directive").and_then(|v| v.to_str().ok()) {
        None => false,
        Some(v) if v.eq_ignore_ascii_case("COPY") => false,
        Some(v) if v.eq_ignore_ascii_case("REPLACE") => true,
        Some(_) => return Ok(bad_request("InvalidArgument", "Unknown metadata directive.", key)),
    };
    let tagging_replace = match headers.get("x-amz-tagging-directive").and_then(|v| v.to_str().ok()) {
        None => false,
        Some(v) if v.eq_ignore_ascii_case("COPY") => false,
        Some(v) if v.eq_ignore_ascii_case("REPLACE") => true,
        Some(_) => return Ok(bad_request("InvalidArgument", "Unknown tagging directive.", key)),
    };
    let dst_bkt_cfg = state.bucket_config_reader.load_bucket(b_id);
    let dst_will_encrypt = match crate::kms::validate_write_sse_config_async(
        &dst_sse_req,
        dst_bkt_cfg.as_deref().and_then(|c| c.encryption()),
        state.sse_master_key.as_deref(),
        kms_provider.as_ref(),
        &state.kms_metrics,
    )
    .await
    {
        Ok(b) => b,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    if src_bucket == bucket && src_key == key && src_vid.is_none() && !replace && !tagging_replace && !dst_will_encrypt && src_sse.is_none() {
        return Ok(bad_request(
            "InvalidRequest",
            "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.",
            key,
        ));
    }
    let mut copy_attrs_obj = if replace {
        let raw = match request_attrs(headers, key) {
            Ok(a) => a,
            Err(resp) => return Ok(resp),
        };
        crate::attrs::Attrs::decode(&raw).unwrap_or_default()
    } else {
        src_attrs.clone()
    };
    if tagging_replace {
        match crate::ops::tagging::parse_tagging_header_from(headers, key) {
            Ok(Some(tag_set)) => {
                copy_attrs_obj.set(crate::attrs::TAG_TAGGING, &crate::attrs::encode_tags(&tag_set));
            }
            Ok(None) => copy_attrs_obj.remove(crate::attrs::TAG_TAGGING),
            Err(resp) => return Ok(resp),
        }
    } else if replace {
        match src_attrs.get(crate::attrs::TAG_TAGGING) {
            Some(raw) => copy_attrs_obj.set(crate::attrs::TAG_TAGGING, raw),
            None => copy_attrs_obj.remove(crate::attrs::TAG_TAGGING),
        }
    }
    copy_attrs_obj.remove(crate::attrs::TAG_RETENTION);
    copy_attrs_obj.remove(crate::attrs::TAG_LEGAL_HOLD);
    copy_attrs_obj.remove(crate::attrs::TAG_SSE);
    if src_flags & AWAN_FLAG_MULTIPART != 0 {
        copy_attrs_obj.remove(crate::attrs::TAG_PART_SIZES);
        if copy_attrs_obj.checksum().is_some_and(|(_, ct, _)| ct == "COMPOSITE") {
            copy_attrs_obj.remove(crate::attrs::TAG_CHECKSUM);
        }
    }
    if let Err(resp) = apply_lock_headers_and_default(&state, b_id, key, headers, &mut copy_attrs_obj, true, false) {
        return Ok(resp);
    }
    copy_attrs_obj.remove(crate::attrs::TAG_ACL);
    if let Err(resp) = apply_object_ownership_and_acl(&state, b_id, key, headers, writer_account, bucket_owner, iam, &mut copy_attrs_obj) {
        return Ok(resp);
    }
    let copy_is_notarized = state.is_notary_enabled()
        && copy_attrs_obj
            .retention()
            .ok()
            .flatten()
            .is_some_and(|r| r.mode == crate::fsm::RetentionMode::Compliance);
    if copy_is_notarized && state.sample_clock().1 {
        return Ok(crate::s3_api::clock_guard_frozen_response(key));
    }

    if src_size > MAX_OBJECT_BODY {
        return Ok(crate::s3_api::entity_too_large(key, MAX_OBJECT_BODY));
    }
    let any_encrypted = src_sse.is_some() || dst_will_encrypt;
    let any_compressed = (src_flags & crate::meta_index::FLAG_COMPRESSED != 0) || state.compresses(bucket);
    let stream_copy = src_size > STREAM_PUT_MIN;
    let copy_budget_charge = if stream_copy {
        crate::volume::STREAM_CHUNK as u64
    } else {
        src_size
    };
    let _copy_budget = if copy_budget_charge > 0 {
        match state.body_budget.acquire_async(copy_budget_charge).await {
            Ok(g) => Some(g),
            Err(_) => {
                return Ok(crate::s3_api::slow_down_response(
                    key,
                    "Please reduce your request rate; in-flight body memory budget exhausted.",
                ));
            }
        }
    } else {
        None
    };

    let plain_bytes = if stream_copy {
        Bytes::new()
    } else if let (Some(ref ss), Some(ref sdek)) = (&src_sse, &src_dek) {
        match state.read_encrypted_object_bytes(
            src_b_id,
            src_key,
            src_version_id,
            src_vol_offset,
            src_size,
            src_flags,
            ss,
            sdek,
        ) {
            Ok(b) => b,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the copy source: {:?}", e))),
        }
    } else {
        let read = match version_opt {
            Some(v) => state.read_version_bytes(src_b_id, src_key, &v),
            None => state.read_object_bytes(src_b_id, src_key, src_vol_offset, src_size, src_flags),
        };
        match read {
            Ok(b) => b,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the copy source: {:?}", e))),
        }
    };
    let copy_plain_sha256 = if !copy_is_notarized {
        None
    } else if stream_copy {
        let st_c = Arc::clone(&state);
        let src_key_s = src_key.to_string();
        let src_sse_c = src_sse.clone();
        let src_dek_c = src_dek.clone();
        let digest = match tokio::task::spawn_blocking(move || {
            let pair = src_sse_c.as_ref().zip(src_dek_c.as_ref());
            st_c.stream_sha256_object_plaintext(
                src_b_id,
                &src_key_s,
                src_version_id,
                src_vol_offset,
                src_size,
                src_flags,
                pair,
            )
        })
        .await
        {
            Ok(Ok(d)) => d,
            Ok(Err(e)) => {
                return Ok(internal_error_response(
                    key,
                    &format!("could not hash copy source plaintext for notary: {:?}", e),
                ))
            }
            Err(e) => {
                return Ok(internal_error_response(
                    key,
                    &format!("copy source notary hash task failed: {:?}", e),
                ))
            }
        };
        Some(crate::s3_api::hex_lower_bytes(&digest))
    } else {
        Some(crate::sha256_hex(&plain_bytes))
    };
    let is_kms_dst = matches!(dst_sse_req, crate::sse::WriteSseRequest::SseKms { .. })
        || (matches!(dst_sse_req, crate::sse::WriteSseRequest::None)
            && matches!(
                dst_bkt_cfg.as_deref().and_then(|c| c.encryption()).map(|e| &e.default_sse),
                Some(crate::sse::BucketDefaultSse::AwsKms { .. })
            ));
    let (_key_guard, stamp, dst_sse_pair) = if is_kms_dst {
        let mut acquired = None;
        for _attempt in 0..3 {
            let reserved = state.reserve_version_stamp(b_id, key);
            let dst_version_id = effective_version_id_for_stamp(reserved);
            let dst_ctx = crate::sse::SseObjectContext::new(b_id, key, dst_version_id);
            let pair = match crate::kms::resolve_write_sse_v3_async(
                &dst_sse_req,
                dst_bkt_cfg.as_deref().and_then(|c| c.encryption()),
                state.sse_master_key.as_deref(),
                kms_provider.as_ref(),
                &state.kms_metrics,
                &dst_ctx,
                false,
                false,
                src_size,
            )
            .await
            {
                Ok(p) => p,
                Err(e) => return Ok(sse_error_response(e, key, false)),
            };
            let guard = state.lock_key(b_id, key).await;
            if state.validate_reserved_version_stamp(b_id, key, reserved) {
                acquired = Some((guard, reserved, pair));
                break;
            }
            drop(guard);
        }
        match acquired {
            Some(v) => v,
            None => {
                let xml = s3_error_xml(
                    "OperationAborted",
                    "A conflicting conditional operation is currently in progress against this resource. Please try again.",
                    key,
                    "req-copy",
                );
                return Ok(Response::builder()
                    .status(StatusCode::CONFLICT)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
        }
    } else {
        let guard = state.lock_key(b_id, key).await;
        let stamp = state.version_stamp(b_id, key);
        let dst_version_id = effective_version_id_for_stamp(stamp);
        let dst_ctx = crate::sse::SseObjectContext::new(b_id, key, dst_version_id);
        let pair = match crate::sse::resolve_write_sse_v3(
            &dst_sse_req,
            dst_bkt_cfg.as_deref().and_then(|c| c.encryption()),
            state.sse_master_key.as_deref(),
            state.sse_kms_store.as_deref(),
            &dst_ctx,
            false,
            false,
            src_size,
        ) {
            Ok(p) => p,
            Err(e) => return Ok(sse_error_response(e, key, false)),
        };
        (guard, stamp, pair)
    };
    if copy_is_notarized && state.sample_clock().1 {
        return Ok(crate::s3_api::clock_guard_frozen_response(key));
    }
    let _notary_flight = if copy_is_notarized {
        state.begin_notary_write_flight()
    } else {
        None
    };
    if let Some(resp) = check_write_precondition(&state, b_id, key, headers) {
        return Ok(resp);
    }
    let reservation = match CapacityReservation::acquire(&state.engine, b_id, key.as_bytes()) {
        Ok(r) => r,
        Err(code) => return Ok(engine_error_response(code, key)),
    };
    let old_info = state
        .engine
        .read()
        .get_object(b_id, key.as_bytes())
        .ok()
        .map(|m| (m.vol_offset, m.size, unpack_flags(m.bucket_flags)));
    let dst_version_id = effective_version_id_for_stamp(stamp);
    let dst_ctx = crate::sse::SseObjectContext::new(b_id, key, dst_version_id);
    if let Some((ref attr, _)) = dst_sse_pair {
        copy_attrs_obj.set_sse(attr);
    }
    let copy_attrs = match copy_attrs_obj.encode() {
        Ok(a) => a,
        Err(_) => return Ok(bad_request("MetadataTooLarge", "Your metadata headers exceed the maximum allowed metadata size.", key)),
    };
    let (bytes, mut dst_etag_hi, mut dst_etag_lo) = if stream_copy {
        (Bytes::new(), src_etag_hi, src_etag_lo)
    } else if let Some((ref dst_attr, ref dst_dek)) = dst_sse_pair {
        let (ct, ct_md5) = match crate::sse::encrypt_full_awe2(
            dst_dek,
            &dst_ctx,
            dst_attr.nonce_prefix_v3(),
            0,
            &plain_bytes,
        ) {
            Ok(x) => x,
            Err(e) => return Ok(internal_error_response(key, &format!("could not encrypt the copy: {}", e))),
        };
        let (hi, lo) = if dst_attr.uses_opaque_etag() {
            super::md5_halves(&ct_md5)
        } else {
            let (hi, lo, _, _) = crate::s3_api::compute_md5(&plain_bytes);
            (hi, lo)
        };
        (Bytes::from(ct), hi, lo)
    } else if src_sse.is_some() || src_flags & AWAN_FLAG_MULTIPART != 0 {
        let (hi, lo, _, _) = crate::s3_api::compute_md5(&plain_bytes);
        (plain_bytes, hi, lo)
    } else {
        (plain_bytes, src_etag_hi, src_etag_lo)
    };
    let flags = if src_size == 0 && dst_sse_pair.is_none() {
        AWAN_FLAG_ACTIVE | AWAN_FLAG_ZERO_BYTE
    } else {
        AWAN_FLAG_ACTIVE
    };
    let flags = flags | stamp.map_or(0, |s| s.0);
    let created_ns = stamp.map(|s| s.1).unwrap_or_else(|| state.unversioned_write_ts(b_id, key));
    if state.etag_mode == crate::EtagMode::WriteUnique && !(stream_copy && any_encrypted) {
        match state.finalize_write_etag(b_id, key, created_ns, dst_etag_hi, dst_etag_lo) {
            Ok((hi, lo)) => {
                dst_etag_hi = hi;
                dst_etag_lo = lo;
            }
            Err(e) => return Ok(internal_error_response(key, &format!("could not derive ETag: {}", e))),
        }
    }
    let dst_ec_vid = ec_version_id_for_stamp(stamp);
    if let Some(ref pool) = state.pool {
        if src_size >= pool.erasure_threshold()
            && dst_sse_pair.is_none()
            && flags & crate::meta_index::FLAG_COMPRESSED == 0
        {
            let k = pool.erasure_config().data_shards;
            if pool.drives_online() < k {
                return Ok(crate::s3_api::service_unavailable_response(
                    key,
                    &format!("insufficient online pool drives for erasure coding: need {}", k),
                ));
            }
        }
    }
    let src_ec_vid = version_opt.as_ref().map(|v| v.id_string());
    let (vol_offset, flags, mut late) = if stream_copy && any_encrypted {
        let src_pair = src_sse.clone().zip(src_dek.clone());
        let dst_pair = dst_sse_pair.clone();
        match state
            .stream_copy_encrypted_object(
                b_id,
                key,
                dst_version_id,
                &copy_attrs,
                flags,
                dst_pair,
                src_b_id,
                src_key,
                src_version_id,
                src_vol_offset,
                src_size,
                src_flags,
                src_pair,
                created_ns,
            )
            .await
        {
            Ok((o, f, ehi, elo)) => {
                dst_etag_hi = ehi;
                dst_etag_lo = elo;
                (o, f, None)
            }
            Err(e) => match S3ServiceState::late_record(&e) {
                Some((o, f)) => (o, f, Some(e)),
                None => return Ok(internal_error_response(key, &format!("could not store the copy: {:?}", e))),
            },
        }
    } else if stream_copy && any_compressed {
        match state
            .stream_copy_compressed_object(
                b_id,
                bucket,
                key,
                &copy_attrs,
                flags,
                src_b_id,
                src_key,
                src_ec_vid,
                src_vol_offset,
                src_size,
                src_flags,
                dst_etag_hi,
                dst_etag_lo,
                created_ns,
            )
            .await
        {
            Ok((o, f, ehi, elo)) => {
                dst_etag_hi = ehi;
                dst_etag_lo = elo;
                (o, f, None)
            }
            Err(e) => match S3ServiceState::late_record(&e) {
                Some((o, f)) => (o, f, Some(e)),
                None => return Ok(internal_error_response(key, &format!("could not store the copy: {:?}", e))),
            },
        }
    } else if stream_copy {
        match state
            .stream_copy_object_version(
                b_id,
                key,
                &copy_attrs,
                flags,
                src_b_id,
                src_key,
                src_ec_vid,
                src_vol_offset,
                src_size,
                src_flags,
                dst_etag_hi,
                dst_etag_lo,
                created_ns,
            )
            .await
        {
            Ok((o, f, ehi, elo)) => {
                dst_etag_hi = ehi;
                dst_etag_lo = elo;
                (o, f, None)
            }
            // Indexed as on success, then answered 500 (#184, owner decision 4B).
            Err(e) => match S3ServiceState::late_record(&e) {
                Some((o, f)) => (o, f, Some(e)),
                None => return Ok(internal_error_response(key, &format!("could not store the copy: {:?}", e))),
            },
        }
    } else {
        match state
            .store_object(b_id, bucket, key, &copy_attrs, &bytes, flags, dst_etag_hi, dst_etag_lo, Some(created_ns))
            .await
        {
            Ok((o, f)) => (o, f, None),
            Err(e) => match S3ServiceState::late_record(&e) {
                Some((o, f)) => (o, f, Some(e)),
                None => return Ok(internal_error_response(key, &format!("could not store the copy: {:?}", e))),
            },
        }
    };
    let etag_hex = md5_to_etag_hex(dst_etag_hi, dst_etag_lo);
    if let Some(ref pool) = state.pool {
        if src_size >= pool.erasure_threshold()
            && dst_sse_pair.is_none()
            && flags & crate::meta_index::FLAG_COMPRESSED == 0
        {
            let ec_res = if stream_copy {
                let pool_c = Arc::clone(pool);
                let state_c = Arc::clone(&state);
                let key_s = key.to_string();
                let vid_c = dst_ec_vid.clone();
                let etag_c = etag_hex.clone();
                tokio::task::spawn_blocking(move || -> Result<(), String> {
                    let (dst_vm, dst_local) = state_c
                        .volume_for(vol_offset)
                        .map_err(|e| format!("{:?}", e))?;
                    let mut reader = dst_vm
                        .open_needle_payload_reader(b_id, dst_local)
                        .map_err(|e| format!("{:?}", e))?;
                    pool_c
                        .write_ec_object_from_reader_version(
                            b_id,
                            &key_s,
                            vid_c,
                            &mut reader,
                            src_size,
                            dst_etag_hi,
                            dst_etag_lo,
                            etag_c,
                            0,
                            created_ns,
                            flags,
                            vol_offset,
                        )
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r)
            } else {
                pool.write_ec_object_from_slice_version(
                    b_id,
                    key,
                    dst_ec_vid.clone(),
                    &bytes,
                    dst_etag_hi,
                    dst_etag_lo,
                    etag_hex.clone(),
                    0,
                    created_ns,
                    flags,
                    vol_offset,
                )
                .map(|_| ())
                .map_err(|e| e.to_string())
            };
            if let Err(e) = ec_res {
                state
                    .rollback_orphan_ec_needle(b_id, key, stamp, old_info.is_some(), created_ns)
                    .await;
                return Ok(crate::s3_api::service_unavailable_response(
                    key,
                    &format!("could not stripe copied object across pool drives: {}", e),
                ));
            }
        } else if dst_ec_vid.is_none() || dst_ec_vid.as_deref() == Some("null") {
            pool.delete_ec_object_version(b_id, key, dst_ec_vid.as_deref(), created_ns);
        }
    }
    let dst_sse_attr = dst_sse_pair.as_ref().map(|(a, _)| a);
    if let Some((extra, ts)) = stamp {
        let vid = match finish_version_put(
            &state,
            b_id,
            key,
            ts,
            flags,
            vol_offset,
            src_size,
            dst_etag_hi,
            dst_etag_lo,
            0,
            reservation,
            crate::events::CommitKind::Copy,
            &etag_hex,
            late.is_none(),
        ) {
            Ok(v) => v,
            Err(r) => return Ok(r),
        };
        if let Some(e) = late.take() {
            return Ok(internal_error_response(key, &format!("could not store the copy: {:?}", e)));
        }
        let notary_headers = if let Some(ref sha_hex) = copy_plain_sha256 {
            let vid_u64 = if extra & crate::meta_index::FLAG_NULL_ID != 0 { 0 } else { ts };
            let (vol_id, local_off, crc) = match state.needle_provenance(b_id, vol_offset) {
                Ok(p) => p,
                Err(e) => return Ok(internal_error_response(key, &format!("could not read needle provenance for notary: {:?}", e))),
            };
            match state.issue_object_notary_receipt_for_commit(
                b_id,
                bucket,
                key,
                vid_u64,
                sha_hex,
                src_size,
                &copy_attrs_obj,
                vol_id,
                local_off,
                crc,
            ) {
                Ok(h) => h,
                Err(e) => return Ok(internal_error_response(key, &format!("object committed on disk, but WORM notary receipt failed: {}", e))),
            }
        } else {
            Vec::new()
        };
        let mut resp = with_sse_headers(
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/xml")
                .header(ETAG, format!("\"{}\"", etag_hex))
                .header("x-amz-version-id", vid),
            dst_sse_attr,
        );
        if let Some(v) = &copied_vid {
            resp = resp.header("x-amz-copy-source-version-id", v.as_str());
        }
        for (k, v) in notary_headers {
            resp = resp.header(k, v);
        }
        return Ok(resp
            .body(full_body(Bytes::from(copy_object_result_xml(&etag_hex, &crate::versions::iso8601(ts)))))
            .or_500());
    }
    if let Err(code) = state.commit_unversioned_put(
        b_id,
        bucket,
        key,
        vol_offset,
        src_size,
        dst_etag_hi,
        dst_etag_lo,
        0,
        flags,
        created_ns,
        old_info,
        crate::events::CommitKind::Copy,
        &etag_hex,
        late.is_none(),
        reservation,
    ) {
        return Ok(engine_error_response(code, key));
    }
    if let Some(e) = late {
        return Ok(internal_error_response(key, &format!("could not store the copy: {:?}", e)));
    }
    let notary_headers = if let Some(ref sha_hex) = copy_plain_sha256 {
        let (vol_id, local_off, crc) = match state.needle_provenance(b_id, vol_offset) {
            Ok(p) => p,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read needle provenance for notary: {:?}", e))),
        };
        match state.issue_object_notary_receipt_for_commit(
            b_id,
            bucket,
            key,
            0,
            sha_hex,
            src_size,
            &copy_attrs_obj,
            vol_id,
            local_off,
            crc,
        ) {
            Ok(h) => h,
            Err(e) => return Ok(internal_error_response(key, &format!("object committed on disk, but WORM notary receipt failed: {}", e))),
        }
    } else {
        Vec::new()
    };
    let xml = copy_object_result_xml(&etag_hex, &crate::versions::iso8601(created_ns));
    let mut resp = with_sse_headers(
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .header(ETAG, format!("\"{}\"", etag_hex)),
        dst_sse_attr,
    );
    if let Some(v) = &copied_vid {
        resp = resp.header("x-amz-copy-source-version-id", v.as_str());
    }
    for (k, v) in notary_headers {
        resp = resp.header(k, v);
    }
    Ok(resp.body(full_body(Bytes::from(xml))).or_500())
}

/// Bounded hash-and-write pipeline driver for streamed `PutObject` requests, driven by
/// `crate::fsm::pipeline_step`.
type WriterTaskResult = Result<(crate::volume::NeedleWriter, Option<[u8; 16]>), (&'static str, String)>;

struct StreamPipeline {
    state: crate::fsm::PipelineState,
    tx: Option<tokio::sync::mpsc::Sender<crate::work::InflightBuf>>,
    recycle_rx: Option<tokio::sync::mpsc::Receiver<crate::work::InflightBuf>>,
    writer_task: Option<tokio::task::JoinHandle<WriterTaskResult>>,
    cur_buf: crate::work::InflightBuf,
    work: Arc<crate::work::WorkCounters>,
    failure: Option<Result<Response<ResponseBody>, hyper::Error>>,
}

impl StreamPipeline {
    fn new(
        tx: tokio::sync::mpsc::Sender<crate::work::InflightBuf>,
        recycle_rx: tokio::sync::mpsc::Receiver<crate::work::InflightBuf>,
        writer_task: tokio::task::JoinHandle<WriterTaskResult>,
        work: Arc<crate::work::WorkCounters>,
        cap: usize,
    ) -> Self {
        let cur_buf = crate::work::InflightBuf::with_capacity(&work, cap);
        Self {
            state: crate::fsm::PipelineState::Filling,
            tx: Some(tx),
            recycle_rx: Some(recycle_rx),
            writer_task: Some(writer_task),
            cur_buf,
            work,
            failure: None,
        }
    }

    fn release_buffers(&mut self) {
        drop(self.tx.take());
        drop(self.recycle_rx.take());
        self.cur_buf = crate::work::InflightBuf::default();
    }

    fn step(&mut self, event: crate::fsm::PipelineEvent) -> Result<crate::fsm::PipelineState, crate::fsm::Refusal> {
        match crate::fsm::pipeline_step(self.state, event) {
            Ok(next) => {
                self.state = next;
                if next == crate::fsm::PipelineState::Failed {
                    self.release_buffers();
                }
                Ok(next)
            }
            Err(r) => {
                self.state = crate::fsm::PipelineState::Failed;
                self.release_buffers();
                Err(r)
            }
        }
    }

    fn abort(
        &mut self,
        event: crate::fsm::PipelineEvent,
        key: &str,
        resp: Result<Response<ResponseBody>, hyper::Error>,
    ) {
        self.failure = Some(match self.step(event) {
            Ok(crate::fsm::PipelineState::Failed) => resp,
            Ok(_) => Ok(internal_error_response(key, "unexpected pipeline transition")),
            Err(r) => Ok(bad_request(r.code, r.why, key)),
        });
    }

    async fn join_writer(&mut self, key: &str) -> Option<(crate::volume::NeedleWriter, Option<[u8; 16]>)> {
        self.release_buffers();
        let res = match self.writer_task.take() {
            Some(t) => t.await,
            None => {
                self.abort(
                    crate::fsm::PipelineEvent::WriteError,
                    key,
                    Ok(internal_error_response(key, "writer task missing")),
                );
                return None;
            }
        };
        match res {
            Ok(Ok(w)) => Some(w),
            Ok(Err(("IncompleteBody", msg))) => {
                self.abort(
                    crate::fsm::PipelineEvent::LengthMismatch,
                    key,
                    Ok(bad_request("IncompleteBody", &msg, key)),
                );
                None
            }
            Ok(Err((_, msg))) => {
                self.abort(
                    crate::fsm::PipelineEvent::WriteError,
                    key,
                    Ok(internal_error_response(key, &msg)),
                );
                None
            }
            Err(e) => {
                self.abort(
                    crate::fsm::PipelineEvent::WriteError,
                    key,
                    Ok(internal_error_response(key, &format!("writer task failed: {:?}", e))),
                );
                None
            }
        }
    }

    async fn fail_from_writer(&mut self, key: &str) {
        if let Some((w, _)) = self.join_writer(key).await {
            drop(w);
            self.abort(
                crate::fsm::PipelineEvent::WriteError,
                key,
                Ok(internal_error_response(key, "writer task exited unexpectedly")),
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn put_object<B>(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    key: &str,
    path: &str,
    headers: &HeaderMap,
    writer_account: &str,
    bucket_owner: &str,
    iam: Option<&crate::iam::Iam>,
    mut chunk_verifier: Option<crate::auth::ChunkVerifier>,
    body: B,
) -> Result<Response<ResponseBody>, hyper::Error>
where
    // A request body, or a POST form's file part (#119).
    B: hyper::body::Body<Data = Bytes, Error = hyper::Error> + Unpin + Send,
{
    let expected_len = headers.get(CONTENT_LENGTH).and_then(|v| v.to_str().ok()).and_then(|s| s.parse::<usize>().ok());
    let is_chunked = crate::auth::is_aws_chunked(headers);
    let has_te_chunked = headers
        .get_all(hyper::header::TRANSFER_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("chunked")));
    if expected_len.is_none() && !is_chunked && !has_te_chunked {
        let xml = s3_error_xml(
            "MissingContentLength",
            "You must provide the Content-Length HTTP header.",
            key,
            "req-put-len",
        );
        return Ok(Response::builder()
            .status(StatusCode::LENGTH_REQUIRED)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    let mut md5_values = headers.get_all("content-md5").iter();
    let content_md5_hdr = match md5_values.next() {
        Some(v) => {
            let valid = md5_values
                .next()
                .is_none()
                .then(|| v.to_str().ok().map(str::trim))
                .flatten()
                .filter(|s| crate::bucket_config::base64_decode(s).is_ok_and(|b| b.len() == 16));
            let Some(valid_md5) = valid else {
                let xml = s3_error_xml("InvalidDigest", "The Content-MD5 you specified was invalid.", key, "req-bad-digest");
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            };
            Some(valid_md5.to_string())
        }
        None => None,
    };
    let signed_headers = headers.clone();
    let write_sse_req = match crate::sse::parse_write_sse_request(&signed_headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let bkt_cfg = state.bucket_config_reader.load_bucket(b_id);
    let req_checksum = match crate::checksum::requested_checksum(&signed_headers) {
        Ok(c) => c,
        Err(r) => return Ok(bad_request(r.code, r.why, key)),
    };
    let mut put_attrs_map = match request_attrs_map(
        &signed_headers,
        key,
        req_checksum.as_ref().and_then(|(alg, exp)| exp.as_deref().map(|v| (*alg, "FULL_OBJECT", v))),
    ) {
        Ok(a) => a,
        Err(resp) => return Ok(resp),
    };
    if let Err(resp) = apply_lock_headers_and_default(&state, b_id, key, &signed_headers, &mut put_attrs_map, true, true) {
        return Ok(resp);
    }
    let put_is_notarized = state.is_notary_enabled()
        && put_attrs_map
            .retention()
            .ok()
            .flatten()
            .is_some_and(|r| r.mode == crate::fsm::RetentionMode::Compliance);
    if put_is_notarized && state.sample_clock().1 {
        return Ok(crate::s3_api::clock_guard_frozen_response(key));
    }
    if let Err(resp) = apply_object_ownership_and_acl(&state, b_id, key, &signed_headers, writer_account, bucket_owner, iam, &mut put_attrs_map) {
        return Ok(resp);
    }
    let put_attrs = match put_attrs_map.encode() {
        Ok(a) => a,
        Err(_) => return Ok(bad_request("MetadataTooLarge", "Your metadata headers exceed the maximum allowed metadata size.", key)),
    };
    let stream_len = if is_chunked {
        signed_headers
            .get("x-amz-decoded-content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
    } else {
        expected_len.map(|n| n as u64)
    };
    if let Some(len) = stream_len.filter(|&n| n > STREAM_PUT_MIN) {
        let is_kms_stream = matches!(write_sse_req, crate::sse::WriteSseRequest::SseKms { .. })
            || (matches!(write_sse_req, crate::sse::WriteSseRequest::None)
                && matches!(
                    bkt_cfg.as_deref().and_then(|c| c.encryption()).map(|e| &e.default_sse),
                    Some(crate::sse::BucketDefaultSse::AwsKms { .. })
                ));
        let (reserved_stream_stamp, stream_init_vid, deferred_ver) = if is_kms_stream {
            let reserved = state.reserve_version_stamp(b_id, key);
            let vid = effective_version_id_for_stamp(reserved);
            (Some(reserved), vid, false)
        } else {
            (None, 0u64, true)
        };
        let init_ctx = crate::sse::SseObjectContext::new(b_id, key, stream_init_vid);
        let kms_provider = state.kms_provider();
        let resolved_sse = match crate::kms::resolve_write_sse_v3_async(
            &write_sse_req,
            bkt_cfg.as_deref().and_then(|c| c.encryption()),
            state.sse_master_key.as_deref(),
            kms_provider.as_ref(),
            &state.kms_metrics,
            &init_ctx,
            false,
            deferred_ver,
            len,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => return Ok(sse_error_response(e, key, false)),
        };
        let base_flags = if key.ends_with('/') && resolved_sse.is_none() {
            AWAN_FLAG_ACTIVE | AWAN_FLAG_ZERO_BYTE
        } else {
            AWAN_FLAG_ACTIVE
        };
        let (mut stream_sse_attr, stream_dek, stream_dek_commit, disk_payload_len, final_put_attrs) =
            match resolved_sse {
                Some((attr, dek)) => {
                    let disk_len = match crate::sse::stored_len_awe2(len) {
                        Ok(n) => n,
                        Err(_) => return Ok(crate::s3_api::entity_too_large(path, crate::s3_api::MAX_OBJECT_BODY)),
                    };
                    let mut m = put_attrs_map.clone();
                    m.set_sse(&attr);
                    let enc = match m.encode() {
                        Ok(a) => a,
                        Err(_) => return Ok(bad_request("MetadataTooLarge", "Your metadata headers exceed the maximum allowed metadata size.", key)),
                    };
                    let dek_commit = dek.clone();
                    (Some(attr), Some(dek), Some(dek_commit), disk_len, enc)
                }
                None => (None, None, None, len, put_attrs),
            };
        let mut reservation = match CapacityReservation::acquire(&state.engine, b_id, key.as_bytes()) {
            Ok(r) => r,
            Err(code) => return Ok(engine_error_response(code, key)),
        };
        let ticket = state.streams.enter(b_id, key);
        let begin_flags = base_flags
            | reserved_stream_stamp
                .unwrap_or_else(|| state.version_stamp(b_id, key))
                .map_or(0, |s| s.0);
        let mut writer = match state.begin_needle_on_active(b_id, key, &final_put_attrs, disk_payload_len, begin_flags) {
            Ok(w) => w,
            Err(e) => return Ok(internal_error_response(key, &format!("could not store the object: {:?}", e))),
        };
        let declared_sha = match signed_headers.get("x-amz-content-sha256") {
            Some(raw) => match raw.to_str() {
                Ok("UNSIGNED-PAYLOAD")
                | Ok("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
                | Ok("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER")
                | Ok("STREAMING-UNSIGNED-PAYLOAD-TRAILER") => None,
                Ok(h) if h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()) => {
                    Some(h.to_ascii_lowercase())
                }
                _ => {
                    drop(writer);
                    return Ok(bad_request(
                        "XAmzContentSHA256Mismatch",
                        "The provided 'x-amz-content-sha256' header is invalid.",
                        key,
                    ));
                }
            },
            None if signed_headers.contains_key("authorization") => {
                drop(writer);
                return Ok(bad_request(
                    "XAmzContentSHA256Mismatch",
                    "Missing x-amz-content-sha256 header on signed streaming upload.",
                    key,
                ));
            }
            None => None,
        };
        let mut sha = declared_sha.as_ref().map(|_| sha2::Sha256::new());
        let mut notary_plain_sha = put_is_notarized.then(sha2::Sha256::new);
        let mut digest = Some(crate::digest::StreamingDigest::new_md5_only());
        let mut cksum_hasher = req_checksum.as_ref().map(|(alg, _)| crate::checksum::Checksum::new(*alg));
        let trailer_cksum_slot: std::sync::Arc<parking_lot::Mutex<Option<(crate::checksum::ChecksumAlgorithm, String)>>> =
            std::sync::Arc::new(parking_lot::Mutex::new(None));
        let declared_cksum_alg = req_checksum.as_ref().map(|(alg, _)| *alg);
        let mut body = body;
        let cache = &state.sigv4_cache;
        let mut decoder = is_chunked.then(|| {
            let mut verifier = chunk_verifier.take();
            let slot = std::sync::Arc::clone(&trailer_cksum_slot);
            crate::aws_chunked::ChunkedDecoder::with_check(move |ev: crate::aws_chunked::ChunkCheck<'_>| {
                if let Some(v) = verifier.as_mut() {
                    v.check_event(cache, ev)?;
                }
                if let crate::aws_chunked::ChunkCheck::Trailers(trailers) = ev {
                    if let Some(parsed) = crate::checksum::parse_trailer_checksum(trailers, declared_cksum_alg)? {
                        *slot.lock() = Some(parsed);
                    }
                }
                Ok(())
            })
        });
        let idle_timeout = state.body_idle_timeout();
        const COALESCE_CAP: usize = 1024 * 1024;
        let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::work::InflightBuf>(2);
        let (recycle_tx, recycle_rx) = tokio::sync::mpsc::channel::<crate::work::InflightBuf>(2);
        drop(recycle_tx.try_send(crate::work::InflightBuf::with_capacity(&state.work, COALESCE_CAP)));
        let sse_nonce_prefix_v3 = stream_sse_attr.as_ref().map(|a| a.nonce_prefix_v3()).unwrap_or([0; 8]);
        let sse_chunk_ver_id = stream_sse_attr
            .as_ref()
            .map(|a| a.chunk_aad_version_id(stream_init_vid))
            .unwrap_or(0);
        let stream_key_owned = key.to_string();
        let writer_task = tokio::task::spawn_blocking(
            move || -> WriterTaskResult {
                let mut enc_writer = match stream_dek {
                    Some(dek) => {
                        let chunk_ctx = crate::sse::SseObjectContextOwned {
                            bucket_id: b_id,
                            key: stream_key_owned,
                            version_id: sse_chunk_ver_id,
                        };
                        Some(
                            crate::sse::Awe2EncryptWriter::new(&dek, chunk_ctx, sse_nonce_prefix_v3, 0, len)
                                .map_err(|e| ("InternalError", format!("SSE init failed: {}", e)))?,
                        )
                    }
                    None => None,
                };
                let mut plain_fed = 0u64;
                while let Some(mut buf) = rx.blocking_recv() {
                    if plain_fed + buf.len() as u64 > len {
                        return Err((
                            "IncompleteBody",
                            "The body is longer than its declared length.".to_string(),
                        ));
                    }
                    plain_fed += buf.len() as u64;
                    if let Some(ew) = enc_writer.as_mut() {
                        match ew.write(&buf, &mut |ct| writer.write(ct)) {
                            Ok(()) => {}
                            Err(Ok(e)) => return Err(("InternalError", format!("SSE-C encrypt failed: {}", e))),
                            Err(Err(e)) => return Err(("InternalError", format!("could not store the object: {:?}", e))),
                        }
                    } else if let Err(e) = writer.write(&buf) {
                        return Err(("InternalError", format!("could not store the object: {:?}", e)));
                    }
                    buf.clear();
                    drop(recycle_tx.try_send(buf));
                }
                let ct_md5 = match enc_writer.take() {
                    Some(ew) => match ew.finish(|ct| writer.write(ct)) {
                        Ok(m) => Some(m),
                        Err(Ok(e)) => return Err(("InternalError", format!("SSE-C finish failed: {}", e))),
                        Err(Err(e)) => return Err(("InternalError", format!("could not store the object: {:?}", e))),
                    },
                    None => None,
                };
                Ok((writer, ct_md5))
            },
        );
        let mut pipe = StreamPipeline::new(tx, recycle_rx, writer_task, Arc::clone(&state.work), COALESCE_CAP);
        let mut total_fed: u64 = 0;
        type StagedOutcome = (
            crate::volume::NeedleWriter,
            u64,
            u64,
            String,
            Option<(crate::checksum::ChecksumAlgorithm, String)>,
        );
        let mut outcome: Option<StagedOutcome> = None;
        loop {
            match pipe.state {
                crate::fsm::PipelineState::Filling => {
                    let frame = match crate::body_timeout::next_frame_with_idle(&mut body, idle_timeout).await {
                        Ok(Some(Ok(f))) => f,
                        Ok(Some(Err(e))) => {
                            pipe.abort(crate::fsm::PipelineEvent::Disconnect, key, Err(e));
                            continue;
                        }
                        Ok(None) => {
                            if let Err(r) = pipe.step(crate::fsm::PipelineEvent::EndOfBody) {
                                pipe.failure = Some(Ok(bad_request(r.code, r.why, key)));
                            }
                            continue;
                        }
                        Err(crate::body_timeout::BodyIdleTimeout) => {
                            pipe.abort(crate::fsm::PipelineEvent::Disconnect, key, Ok(request_timeout_response(key)));
                            continue;
                        }
                    };
                    if let Ok(data) = frame.into_data() {
                        match pipe.step(crate::fsm::PipelineEvent::Frame) {
                            Ok(crate::fsm::PipelineState::Filling) => {}
                            Ok(_) => {
                                pipe.abort(
                                    crate::fsm::PipelineEvent::WriteError,
                                    key,
                                    Ok(internal_error_response(key, "unexpected pipeline state")),
                                );
                                continue;
                            }
                            Err(r) => {
                                pipe.failure = Some(Ok(bad_request(r.code, r.why, key)));
                                continue;
                            }
                        }
                        if let Some(h) = sha.as_mut() {
                            h.update(&data);
                        }
                        let mut ready_bufs: Vec<crate::work::InflightBuf> = Vec::new();
                        let cur_buf = &mut pipe.cur_buf;
                        let recycle_rx = &mut pipe.recycle_rx;
                        let work = &pipe.work;
                        let Some(digest_ref) = digest.as_mut() else {
                            return Ok(internal_error_response(key, "the PUT pipeline lost its digest while filling"));
                        };
                        let mut append_decoded = |mut d: &[u8]| -> Result<(), String> {
                            if total_fed + d.len() as u64 > len {
                                return Err("more bytes than the declared length".to_string());
                            }
                            total_fed += d.len() as u64;
                            digest_ref.update(d);
                            if let Some(h) = notary_plain_sha.as_mut() {
                                h.update(d);
                            }
                            if let Some(h) = cksum_hasher.as_mut() {
                                h.update(d);
                            }
                            while !d.is_empty() {
                                let room = COALESCE_CAP - cur_buf.len();
                                let n = room.min(d.len());
                                cur_buf.extend_from_slice(&d[..n]);
                                d = &d[n..];
                                if cur_buf.len() == COALESCE_CAP {
                                    let next = recycle_rx
                                        .as_mut()
                                        .and_then(|rx| rx.try_recv().ok())
                                        .unwrap_or_else(|| crate::work::InflightBuf::with_capacity(work, COALESCE_CAP));
                                    ready_bufs.push(std::mem::replace(cur_buf, next));
                                }
                            }
                            Ok(())
                        };
                        let fed = match decoder.as_mut() {
                            Some(dec) => dec.push(&data, &mut append_decoded),
                            None => append_decoded(&data).map_err(crate::aws_chunked::PushError::Sink),
                        };
                        match fed {
                            Ok(()) => {}
                            Err(crate::aws_chunked::PushError::Decode(e)) => {
                                let status = if e == "SignatureDoesNotMatch" {
                                    StatusCode::FORBIDDEN
                                } else {
                                    StatusCode::BAD_REQUEST
                                };
                                let resp = Response::builder()
                                    .status(status)
                                    .header(CONTENT_TYPE, "application/xml")
                                    .body(full_body(Bytes::from(s3_error_xml(e, "Error decoding chunked body", key, "req-put-obj"))))
                                    .or_500();
                                pipe.abort(crate::fsm::PipelineEvent::HashError, key, Ok(resp));
                                drain_body(&mut body, 64 << 20).await;
                                continue;
                            }
                            Err(crate::aws_chunked::PushError::Sink(e)) if e.starts_with("more bytes") => {
                                pipe.abort(
                                    crate::fsm::PipelineEvent::LengthMismatch,
                                    key,
                                    Ok(bad_request("IncompleteBody", "The body is longer than its declared length.", key)),
                                );
                                continue;
                            }
                            Err(crate::aws_chunked::PushError::Sink(e)) => {
                                pipe.abort(
                                    crate::fsm::PipelineEvent::WriteError,
                                    key,
                                    Ok(internal_error_response(key, &format!("could not store the object: {}", e))),
                                );
                                continue;
                            }
                        }
                        for full_buf in ready_bufs {
                            let send_err = match pipe.tx.as_ref() {
                                Some(sender) => sender.send(full_buf).await.is_err(),
                                None => true,
                            };
                            if send_err {
                                pipe.fail_from_writer(key).await;
                                break;
                            }
                        }
                    }
                }
                crate::fsm::PipelineState::Draining => {
                    if !pipe.cur_buf.is_empty() {
                        let tail = std::mem::take(&mut pipe.cur_buf);
                        let send_err = match pipe.tx.as_ref() {
                            Some(sender) => sender.send(tail).await.is_err(),
                            None => true,
                        };
                        if send_err {
                            pipe.fail_from_writer(key).await;
                            continue;
                        }
                    }
                    let Some((writer, ct_md5)) = pipe.join_writer(key).await else {
                        continue;
                    };
                    if decoder.as_ref().is_some_and(|d| d.finish().is_err()) || writer.written() != disk_payload_len {
                        drop(writer);
                        pipe.abort(
                            crate::fsm::PipelineEvent::LengthMismatch,
                            key,
                            Ok(bad_request(
                                "IncompleteBody",
                                "You did not provide the number of bytes specified by the Content-Length HTTP header.",
                                key,
                            )),
                        );
                        continue;
                    }
                    if let (Some(h), Some(want)) = (sha.take(), declared_sha.as_ref()) {
                        let got: String = h.finalize().iter().map(|b| format!("{:02x}", b)).collect();
                        if &got != want {
                            drop(writer);
                            pipe.abort(
                                crate::fsm::PipelineEvent::HashError,
                                key,
                                Ok(bad_request(
                                    "XAmzContentSHA256Mismatch",
                                    "The provided 'x-amz-content-sha256' header does not match what was computed.",
                                    key,
                                )),
                            );
                            continue;
                        }
                    }
                    let Some(done_digest) = digest.take() else {
                        return Ok(internal_error_response(key, "the PUT pipeline's digest was already taken"));
                    };
                    let (etag_hi, etag_lo, etag_hex, raw_md5, _) = done_digest.finalize();
                    if let Some(ref content_md5) = content_md5_hdr {
                        if content_md5 != &crate::digest::base64_encode(&raw_md5) {
                            drop(writer);
                            pipe.abort(
                                crate::fsm::PipelineEvent::HashError,
                                key,
                                Ok(bad_request("BadDigest", "The Content-MD5 you specified did not match what we received.", key)),
                            );
                            continue;
                        }
                    }
                    let (etag_hi, etag_lo, etag_hex) = if let (Some(ref attr), Some(cm)) = (&stream_sse_attr, ct_md5) {
                        if attr.uses_opaque_etag() {
                            let (hi, lo) = super::md5_halves(&cm);
                            let hex: String = cm.iter().map(|b| format!("{:02x}", b)).collect();
                            (hi, lo, hex)
                        } else {
                            (etag_hi, etag_lo, etag_hex)
                        }
                    } else {
                        (etag_hi, etag_lo, etag_hex)
                    };
                    let trailer_cksum = trailer_cksum_slot.lock().take();
                    let trailer_promised = signed_headers.contains_key("x-amz-trailer");
                    if trailer_promised && trailer_cksum.is_none() {
                        drop(writer);
                        pipe.abort(
                            crate::fsm::PipelineEvent::HashError,
                            key,
                            Ok(bad_request(
                                "BadDigest",
                                "The declared x-amz-trailer checksum was not provided in the chunked body.",
                                key,
                            )),
                        );
                        continue;
                    }
                    let stream_cksum_out = match (req_checksum.as_ref(), cksum_hasher.take()) {
                        (Some((alg, expected_opt)), Some(h)) => {
                            let got = h.finish_base64();
                            if let Some(expected) = expected_opt {
                                if &got != expected {
                                    drop(writer);
                                    pipe.abort(
                                        crate::fsm::PipelineEvent::HashError,
                                        key,
                                        Ok(bad_request("BadDigest", "The checksum you specified did not match what we received.", key)),
                                    );
                                    continue;
                                }
                            }
                            if let Some((t_alg, ref t_val)) = trailer_cksum {
                                if t_alg != *alg || &got != t_val {
                                    drop(writer);
                                    pipe.abort(
                                        crate::fsm::PipelineEvent::HashError,
                                        key,
                                        Ok(bad_request("BadDigest", "The checksum you specified did not match what we received.", key)),
                                    );
                                    continue;
                                }
                            }
                            Some((*alg, got))
                        }
                        _ => {
                            if trailer_cksum.is_some() {
                                drop(writer);
                                pipe.abort(
                                    crate::fsm::PipelineEvent::HashError,
                                    key,
                                    Ok(bad_request(
                                        "InvalidRequest",
                                        "Checksum trailer requires x-amz-trailer or x-amz-sdk-checksum-algorithm header.",
                                        key,
                                    )),
                                );
                                continue;
                            }
                            None
                        }
                    };
                    match pipe.step(crate::fsm::PipelineEvent::Drained) {
                        Ok(crate::fsm::PipelineState::Done) => {
                            outcome = Some((writer, etag_hi, etag_lo, etag_hex, stream_cksum_out));
                        }
                        Ok(_) => {
                            drop(writer);
                            pipe.abort(
                                crate::fsm::PipelineEvent::WriteError,
                                key,
                                Ok(internal_error_response(key, "unexpected pipeline completion state")),
                            );
                        }
                        Err(r) => {
                            drop(writer);
                            pipe.failure = Some(Ok(bad_request(r.code, r.why, key)));
                        }
                    }
                }
                crate::fsm::PipelineState::Failed => {
                    pipe.release_buffers();
                    if let Some(t) = pipe.writer_task.take() {
                        if let Ok(Ok((w, _))) = t.await {
                            drop(w);
                        }
                    }
                    drop(ticket);
                    return pipe
                        .failure
                        .unwrap_or_else(|| Ok(internal_error_response(key, "streamed PUT pipeline failed")));
                }
                crate::fsm::PipelineState::Done => break,
            }
        }
        let Some((mut writer, etag_hi, etag_lo, etag_hex, stream_cksum_out)) = outcome else {
            return Ok(internal_error_response(key, "the PUT pipeline finished without an outcome"));
        };
        let stream_plain_sha256: Option<String> = notary_plain_sha
            .take()
            .map(|h| crate::s3_api::hex_lower_bytes(&h.finalize()));
        let _key_guard = state.lock_key(b_id, key).await;
        if put_is_notarized && state.sample_clock().1 {
            drop(writer);
            return Ok(crate::s3_api::clock_guard_frozen_response(key));
        }
        let _notary_flight = if put_is_notarized {
            state.begin_notary_write_flight()
        } else {
            None
        };
        if let Some(resp) = check_write_precondition(&state, b_id, key, &signed_headers) {
            return Ok(resp);
        }
        if let Err(code) = reservation.ensure_room(&state.engine, b_id, key.as_bytes()) {
            return Ok(engine_error_response(code, key));
        }
        let old_info = state
            .engine
            .read()
            .get_object(b_id, key.as_bytes())
            .ok()
            .map(|m| (m.vol_offset, m.size, unpack_flags(m.bucket_flags)));
        let stamp = if let Some(reserved) = reserved_stream_stamp {
            if !state.validate_reserved_version_stamp(b_id, key, reserved) {
                // Drop unfinished needle cleanly without indexing or committing; S3 client retries cleanly.
                drop(writer);
                let xml = s3_error_xml(
                    "OperationAborted",
                    "A conflicting conditional operation is currently in progress against this resource. Please try again.",
                    key,
                    "req-put-stream",
                );
                return Ok(Response::builder()
                    .status(StatusCode::CONFLICT)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
            reserved
        } else {
            state.version_stamp(b_id, key)
        };
        let final_version_id = effective_version_id_for_stamp(stamp);
        if reserved_stream_stamp.is_none() {
            if let (Some(ref mut sse_attr), Some(dek)) = (&mut stream_sse_attr, stream_dek_commit) {
                let final_ctx = crate::sse::SseObjectContext::new(b_id, key, final_version_id);
                let rebound = match sse_attr.rebind_for_commit(
                    &dek,
                    &write_sse_req,
                    state.sse_master_key.as_deref(),
                    state.sse_kms_store.as_deref(),
                    &final_ctx,
                    len,
                ) {
                    Ok(a) => a,
                    Err(e) => return Ok(sse_error_response(e, key, false)),
                };
                drop(dek);
                *sse_attr = rebound;
                put_attrs_map.set_sse(sse_attr);
                let updated_attrs = match put_attrs_map.encode() {
                    Ok(a) => a,
                    Err(_) => return Ok(internal_error_response(key, "could not encode finalized SSE attributes")),
                };
                if let Err(e) = writer.update_attrs(&updated_attrs) {
                    return Ok(internal_error_response(key, &format!("could not update finalized SSE attributes: {:?}", e)));
                }
            }
        } else {
            drop(stream_dek_commit);
        }
        let attrs_flag = if final_put_attrs.is_empty() { 0 } else { crate::meta_index::FLAG_ATTRS };
        let flags = base_flags | attrs_flag | stamp.map_or(0, |s| s.0);
        if flags & FORMAT_2_FLAGS != 0 && writer.volume().format() < 2 {
            return Ok(internal_error_response(
                key,
                "the bucket's versioning changed while the object was uploaded; send it again",
            ));
        }
        writer.set_flags(flags);
        let created_ns = stamp.map(|s| s.1).unwrap_or_else(|| state.unversioned_write_ts(b_id, key));
        let (etag_hi, etag_lo, etag_hex) = if state.etag_mode == crate::EtagMode::WriteUnique {
            let (hi, lo) = match state.finalize_write_etag(b_id, key, created_ns, etag_hi, etag_lo) {
                Ok(pair) => pair,
                Err(e) => return Ok(internal_error_response(key, &format!("could not derive ETag: {}", e))),
            };
            (hi, lo, md5_to_etag_hex(hi, lo))
        } else {
            (etag_hi, etag_lo, etag_hex)
        };
        if let Some(ref pool) = state.pool {
            if len >= pool.erasure_threshold() && stream_sse_attr.is_none() {
                let k = pool.erasure_config().data_shards;
                if pool.drives_online() < k {
                    return Ok(crate::s3_api::service_unavailable_response(
                        key,
                        &format!("insufficient online pool drives for erasure coding: need {}", k),
                    ));
                }
            }
        }
        writer.set_created_at(created_ns);
        let first_vm = Arc::clone(writer.volume());
        let first_offset = global_offset(first_vm.id(), writer.offset());
        // A failure after the header is on disk leaves a record recovery will replay, so the
        // live index follows what a restart would show (#184, owner decision 4B).
        let (first_loc, mut late) = match writer.finish(etag_hi, etag_lo) {
            Ok(l) => (l, None),
            Err(VolumeError::AfterRecord { loc, flags, cause }) => (loc, Some(VolumeError::AfterRecord { loc, flags, cause })),
            Err(e) => return Ok(internal_error_response(key, &format!("could not store the object: {:?}", e))),
        };
        state.streams.note_append(b_id, key, first_offset);
        let (vm, loc, vol_offset) = if stamp.is_none() && ticket.appended_after(first_offset) {
            if let Some(e) = late.take() {
                // A later record of the key wins at a restart, and the live index shows it.
                return Ok(internal_error_response(key, &format!("could not store the object: {:?}", e)));
            }
            let moved = {
                let (st, k, fvm) = (Arc::clone(&state), key.to_string(), Arc::clone(&first_vm));
                tokio::task::spawn_blocking(move || {
                    st.relocate_needle(b_id, &k, &fvm, &first_loc, flags, etag_hi, etag_lo, Some(created_ns))
                })
                .await
            };
            match moved {
                Ok(Ok(moved)) => moved,
                Ok(Err(VolumeError::AfterRecord { loc, flags: f, cause })) => {
                    let g = global_offset(loc.volume_id, loc.offset);
                    late = Some(VolumeError::AfterRecord { loc, flags: f, cause });
                    (Arc::clone(&first_vm), loc, g)
                }
                Ok(Err(e)) => return Ok(internal_error_response(key, &format!("could not store the object: {:?}", e))),
                Err(e) => return Ok(internal_error_response(key, &format!("could not store the object: {:?}", e))),
            }
        } else {
            (first_vm, first_loc, first_offset)
        };
        if late.is_none() {
            if let Err(e) = state.make_durable(&vm, b_id, loc.seq).await {
                late = Some(VolumeError::AfterRecord { loc, flags, cause: format!("could not sync the object: {:?}", e) });
            }
        }
        drop(ticket);
        state.total_volume_bytes.fetch_add(loc.total_len, Ordering::Relaxed);
        if let Some(ref pool) = state.pool {
            let ec_vid = ec_version_id_for_stamp(stamp);
            if len >= pool.erasure_threshold() && stream_sse_attr.is_none() {
                let pool_c = Arc::clone(pool);
                let vm_c = Arc::clone(&vm);
                let key_s = key.to_string();
                let etag_c = etag_hex.clone();
                let local_off = loc.offset;
                let ec_res = tokio::task::spawn_blocking(move || -> Result<(), String> {
                    let mut reader = vm_c
                        .open_needle_payload_reader(b_id, local_off)
                        .map_err(|e| format!("{:?}", e))?;
                    pool_c
                        .write_ec_object_from_reader_version(
                            b_id,
                            &key_s,
                            ec_vid,
                            &mut reader,
                            len,
                            etag_hi,
                            etag_lo,
                            etag_c,
                            0,
                            created_ns,
                            flags,
                            vol_offset,
                        )
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r);
                if let Err(e) = ec_res {
                    state
                        .rollback_orphan_ec_needle(b_id, key, stamp, old_info.is_some(), created_ns)
                        .await;
                    return Ok(crate::s3_api::service_unavailable_response(
                        key,
                        &format!("could not stripe object across pool drives: {}", e),
                    ));
                }
            } else if ec_vid.is_none() || ec_vid.as_deref() == Some("null") {
                pool.delete_ec_object_version(b_id, key, ec_vid.as_deref(), created_ns);
            }
        }
        state.hook("put_stored", key);
        let stream_cksum_ref = stream_cksum_out.as_ref().map(|(a, v)| (*a, v.as_str()));
        let need_cksum_delta = late.is_none()
            && stream_cksum_out.is_some()
            && req_checksum.as_ref().is_some_and(|(_, exp)| exp.is_none());
        let mut committed_vid_for_cksum: Option<String> = None;
        let mut committed_vid_u64 = 0u64;
        let mut answer = if let Some((extra, ts)) = stamp {
            match finish_version_put(
                &state,
                b_id,
                key,
                ts,
                flags,
                vol_offset,
                len,
                etag_hi,
                etag_lo,
                0,
                reservation,
                crate::events::CommitKind::Put,
                &etag_hex,
                late.is_none(),
            ) {
                Ok(vid) => {
                    committed_vid_for_cksum = Some(vid.clone());
                    if extra & crate::meta_index::FLAG_NULL_ID == 0 {
                        committed_vid_u64 = ts;
                    }
                    let resp_vid = (extra & crate::meta_index::FLAG_NULL_ID == 0).then_some(vid.as_str());
                    let exp = crate::lifecycle::expiration_header_for_attrs(&state, b_id, key, len, &put_attrs_map, created_ns);
                    with_expiration(put_ok_response(&etag_hex, resp_vid, stream_cksum_ref, stream_sse_attr.as_ref()), exp)
                }
                Err(r) => r,
            }
        } else {
            let resp = finish_put(&state, b_id, bucket, key, old_info, vol_offset, len, etag_hi, etag_lo, flags, &etag_hex, created_ns, stream_cksum_ref, stream_sse_attr.as_ref(), reservation, late.is_none());
            let exp = crate::lifecycle::expiration_header_for_attrs(&state, b_id, key, len, &put_attrs_map, created_ns);
            with_expiration(resp, exp)
        };
        if need_cksum_delta && answer.status() == StatusCode::OK {
            if let Some((alg, ref val)) = stream_cksum_out {
                let mut ck_update = crate::attrs::Attrs::new();
                ck_update.set_checksum(alg, "FULL_OBJECT", val);
                if let Ok((key_state, target_vid, resp_vid, base_upper_ns, dm_info, _)) =
                    state.resolve_attr_target_locked(b_id, key, committed_vid_for_cksum.as_deref())
                {
                    let _ = state
                        .set_attribute_group_locked(
                            b_id,
                            key,
                            key_state,
                            target_vid,
                            resp_vid,
                            base_upper_ns,
                            dm_info,
                            ck_update,
                        )
                        .await;
                }
            }
        }
        if late.is_none() && answer.status() == StatusCode::OK {
            if let Some(ref sha_hex) = stream_plain_sha256 {
                match state.issue_object_notary_receipt_for_commit(
                    b_id,
                    bucket,
                    key,
                    committed_vid_u64,
                    sha_hex,
                    len,
                    &put_attrs_map,
                    loc.volume_id,
                    loc.offset,
                    loc.payload_crc32c,
                ) {
                    Ok(hdrs) => {
                        for (k, v) in hdrs {
                            if let Ok(hv) = hyper::header::HeaderValue::from_str(&v) {
                                answer.headers_mut().insert(k, hv);
                            }
                        }
                    }
                    Err(e) => {
                        return Ok(internal_error_response(
                            key,
                            &format!("object committed on disk, but WORM notary receipt failed: {}", e),
                        ));
                    }
                }
            }
        }
        return Ok(after_late_failure(key, late, answer));
    }
    let _put_hash_guard = state.md5_batcher.enter_inflight_put_for_len(expected_len);
    let (raw_bytes, _body_guard) = match read_body_admitted(&state.body_budget, &state.work, body, MAX_OBJECT_BODY + CHUNK_FRAMING_SLACK, expected_len.map(|n| n as u64), state.body_idle_timeout(), path).await? {
        Ok(b) => b,
        Err(resp) => return Ok(resp),
    };
    if !crate::auth::payload_hash_ok(&signed_headers, &raw_bytes) {
        let xml = s3_error_xml(
            "XAmzContentSHA256Mismatch",
            "The provided 'x-amz-content-sha256' header does not match what was computed.",
            key,
            "req-sha256",
        );
        return Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }

    if let Some(exp) = expected_len {
        if raw_bytes.len() < exp {
            let xml = s3_error_xml(
                "IncompleteBody",
                "You did not provide the number of bytes specified by the Content-Length HTTP header.",
                key,
                "req-inc",
            );
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    }

    let mut buf_trailer_cksum: Option<(crate::checksum::ChecksumAlgorithm, String)> = None;
    let declared_buf_alg = req_checksum.as_ref().map(|(alg, _)| *alg);
    let decoded_bytes = if is_chunked {
        let mut verifier = chunk_verifier.take();
        let cache = &state.sigv4_cache;
        match crate::aws_chunked::decode_aws_chunked_with_check(&raw_bytes, |ev| {
            if let Some(v) = verifier.as_mut() {
                v.check_event(cache, ev)?;
            }
            if let crate::aws_chunked::ChunkCheck::Trailers(trailers) = ev {
                if let Some(parsed) = crate::checksum::parse_trailer_checksum(trailers, declared_buf_alg)? {
                    buf_trailer_cksum = Some(parsed);
                }
            }
            Ok(())
        }) {
            Ok(b) => {
                if let Some(exp_decoded) = signed_headers
                    .get("x-amz-decoded-content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    if (b.len() as u64) != exp_decoded {
                        return Ok(bad_request(
                            "IncompleteBody",
                            "Decoded chunked body length does not match x-amz-decoded-content-length.",
                            key,
                        ));
                    }
                }
                b
            }
            Err(e) => {
                let xml = s3_error_xml(e, "Error decoding chunked body", key, "req-put-obj");
                return Ok(Response::builder()
                    .status(if e == "SignatureDoesNotMatch" {
                        StatusCode::FORBIDDEN
                    } else {
                        StatusCode::BAD_REQUEST
                    })
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
        }
    } else {
        raw_bytes
    };
    if signed_headers.contains_key("x-amz-trailer") && buf_trailer_cksum.is_none() {
        return Ok(bad_request(
            "BadDigest",
            "The declared x-amz-trailer checksum was not provided in the chunked body.",
            key,
        ));
    }

    let payload_len = decoded_bytes.len() as u64;
    let raw_md5 = state.md5_batcher.hash_bytes(&decoded_bytes).await;
    drop(_put_hash_guard);
    let (etag_hi, etag_lo) = super::md5_halves(&raw_md5);
    let etag_hex = crate::s3_api::md5_to_etag_hex(etag_hi, etag_lo);

    if let Some(ref content_md5) = content_md5_hdr {
        let expected_b64 = crate::digest::base64_encode(&raw_md5);
        if content_md5 != &expected_b64 {
            let xml = s3_error_xml("BadDigest", "The Content-MD5 you specified did not match what we received.", key, "req-bad-digest");
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    }

    let final_etag_hex = if decoded_bytes.is_empty() {
        "d41d8cd98f00b204e9800998ecf8427e".to_string()
    } else {
        etag_hex
    };

    let flags = if key.ends_with('/') || decoded_bytes.is_empty() {
        AWAN_FLAG_ACTIVE | AWAN_FLAG_ZERO_BYTE
    } else {
        AWAN_FLAG_ACTIVE
    };

    let buf_cksum_out = if let Some((alg, expected_opt)) = req_checksum {
        let mut h = crate::checksum::Checksum::new(alg);
        h.update(&decoded_bytes);
        let got = h.finish_base64();
        if let Some(expected) = expected_opt {
            if got != expected {
                return Ok(bad_request("BadDigest", "The checksum you specified did not match what we received.", key));
            }
        }
        if let Some((t_alg, ref t_val)) = buf_trailer_cksum {
            if t_alg != alg || &got != t_val {
                return Ok(bad_request("BadDigest", "The checksum you specified did not match what we received.", key));
            }
        }
        Some((alg, got))
    } else if let Some((t_alg, t_val)) = buf_trailer_cksum {
        let mut h = crate::checksum::Checksum::new(t_alg);
        h.update(&decoded_bytes);
        let got = h.finish_base64();
        if got != t_val {
            return Ok(bad_request("BadDigest", "The checksum you specified did not match what we received.", key));
        }
        Some((t_alg, got))
    } else {
        None
    };
    let mut buf_attrs_map = match request_attrs_map(
        &signed_headers,
        key,
        buf_cksum_out.as_ref().map(|(a, v)| (*a, "FULL_OBJECT", v.as_str())),
    ) {
        Ok(a) => a,
        Err(resp) => return Ok(resp),
    };
    if let Err(resp) = apply_lock_headers_and_default(&state, b_id, key, &signed_headers, &mut buf_attrs_map, true, true) {
        return Ok(resp);
    }
    let buf_is_notarized = state.is_notary_enabled()
        && buf_attrs_map
            .retention()
            .ok()
            .flatten()
            .is_some_and(|r| r.mode == crate::fsm::RetentionMode::Compliance);
    let buf_plain_sha256: Option<String> = buf_is_notarized.then(|| crate::sha256_hex(&decoded_bytes));
    if let Err(resp) = apply_object_ownership_and_acl(&state, b_id, key, &signed_headers, writer_account, bucket_owner, iam, &mut buf_attrs_map) {
        return Ok(resp);
    }

    let is_kms_buf_write = matches!(write_sse_req, crate::sse::WriteSseRequest::SseKms { .. })
        || (matches!(write_sse_req, crate::sse::WriteSseRequest::None)
            && matches!(
                bkt_cfg.as_deref().and_then(|c| c.encryption()).map(|e| &e.default_sse),
                Some(crate::sse::BucketDefaultSse::AwsKms { .. })
            ));
    let (_key_guard, stamp, resolved_buf_sse) = if is_kms_buf_write {
        let kms_provider = state.kms_provider();
        let mut acquired = None;
        for _attempt in 0..3 {
            let reserved = state.reserve_version_stamp(b_id, key);
            let version_id = effective_version_id_for_stamp(reserved);
            let buf_ctx = crate::sse::SseObjectContext::new(b_id, key, version_id);
            let resolved = match crate::kms::resolve_write_sse_v3_async(
                &write_sse_req,
                bkt_cfg.as_deref().and_then(|c| c.encryption()),
                state.sse_master_key.as_deref(),
                kms_provider.as_ref(),
                &state.kms_metrics,
                &buf_ctx,
                false,
                false,
                payload_len,
            )
            .await
            {
                Ok(r) => r,
                Err(e) => return Ok(sse_error_response(e, key, false)),
            };
            let guard = state.lock_key(b_id, key).await;
            if state.validate_reserved_version_stamp(b_id, key, reserved) {
                acquired = Some((guard, reserved, resolved));
                break;
            }
            drop(guard);
        }
        match acquired {
            Some(v) => v,
            None => {
                let xml = s3_error_xml(
                    "OperationAborted",
                    "A conflicting conditional operation is currently in progress against this resource. Please try again.",
                    key,
                    "req-put",
                );
                return Ok(Response::builder()
                    .status(StatusCode::CONFLICT)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
        }
    } else {
        let guard = state.lock_key(b_id, key).await;
        let stamp = state.version_stamp(b_id, key);
        let version_id = effective_version_id_for_stamp(stamp);
        let buf_ctx = crate::sse::SseObjectContext::new(b_id, key, version_id);
        let resolved = match crate::sse::resolve_write_sse_v3(
            &write_sse_req,
            bkt_cfg.as_deref().and_then(|c| c.encryption()),
            state.sse_master_key.as_deref(),
            state.sse_kms_store.as_deref(),
            &buf_ctx,
            false,
            false,
            payload_len,
        ) {
            Ok(r) => r,
            Err(e) => return Ok(sse_error_response(e, key, false)),
        };
        (guard, stamp, resolved)
    };
    if buf_is_notarized && state.sample_clock().1 {
        return Ok(crate::s3_api::clock_guard_frozen_response(key));
    }
    let _notary_flight = if buf_is_notarized {
        state.begin_notary_write_flight()
    } else {
        None
    };
    if let Some(resp) = check_write_precondition(&state, b_id, key, &signed_headers) {
        return Ok(resp);
    }
    let reservation = match CapacityReservation::acquire(&state.engine, b_id, key.as_bytes()) {
        Ok(r) => r,
        Err(code) => return Ok(engine_error_response(code, key)),
    };
    let old_info = {
        let engine = state.engine.read();
        engine
            .get_object(b_id, key.as_bytes())
            .ok()
            .map(|m| (m.vol_offset, m.size, unpack_flags(m.bucket_flags)))
    };
    let version_id = effective_version_id_for_stamp(stamp);
    let buf_ctx = crate::sse::SseObjectContext::new(b_id, key, version_id);
    let (buf_sse_attr, stored_bytes, etag_hi, etag_lo, final_etag_hex, flags) = if let Some((attr, dek)) = resolved_buf_sse {
        let (ct, ct_md5) = match crate::sse::encrypt_full_awe2(&dek, &buf_ctx, attr.nonce_prefix_v3(), 0, &decoded_bytes) {
            Ok(r) => r,
            Err(e) => return Ok(internal_error_response(key, &format!("SSE encrypt failed: {}", e))),
        };
        buf_attrs_map.set_sse(&attr);
        let (hi, lo, hex) = if attr.uses_opaque_etag() {
            let (hi, lo) = super::md5_halves(&ct_md5);
            let hex: String = ct_md5.iter().map(|b| format!("{:02x}", b)).collect();
            (hi, lo, hex)
        } else {
            (etag_hi, etag_lo, final_etag_hex)
        };
        (Some(attr), Bytes::from(ct), hi, lo, hex, AWAN_FLAG_ACTIVE)
    } else {
        (None, decoded_bytes, etag_hi, etag_lo, final_etag_hex, flags)
    };
    let buf_attrs = match buf_attrs_map.encode() {
        Ok(a) => a,
        Err(_) => return Ok(bad_request("MetadataTooLarge", "Your metadata headers exceed the maximum allowed metadata size.", key)),
    };
    let flags = flags | stamp.map_or(0, |s| s.0);
    let created_ns = stamp.map(|s| s.1).unwrap_or_else(|| state.unversioned_write_ts(b_id, key));
    let (etag_hi, etag_lo, final_etag_hex) = if state.etag_mode == crate::EtagMode::WriteUnique {
        let (hi, lo) = match state.finalize_write_etag(b_id, key, created_ns, etag_hi, etag_lo) {
            Ok(pair) => pair,
            Err(e) => return Ok(internal_error_response(key, &format!("could not derive ETag: {}", e))),
        };
        (hi, lo, md5_to_etag_hex(hi, lo))
    } else {
        (etag_hi, etag_lo, final_etag_hex)
    };
    let ec_vid = ec_version_id_for_stamp(stamp);
    if let Some(ref pool) = state.pool {
        if payload_len >= pool.erasure_threshold()
            && buf_sse_attr.is_none()
            && flags & crate::meta_index::FLAG_COMPRESSED == 0
        {
            let k = pool.erasure_config().data_shards;
            if pool.drives_online() < k {
                return Ok(crate::s3_api::service_unavailable_response(
                    key,
                    &format!("insufficient online pool drives for erasure coding: need {}", k),
                ));
            }
        }
    }
    let (vol_offset, flags, late) = match state
        .store_object(b_id, bucket, key, &buf_attrs, &stored_bytes, flags, etag_hi, etag_lo, Some(created_ns))
        .await
    {
        Ok((o, f)) => (o, f, None),
        Err(e) => match S3ServiceState::late_record(&e) {
            Some((o, f)) => (o, f, Some(e)),
            None => return Ok(internal_error_response(key, &format!("could not store the object: {:?}", e))),
        },
    };
    if let Some(ref pool) = state.pool {
        if payload_len >= pool.erasure_threshold()
            && buf_sse_attr.is_none()
            && flags & crate::meta_index::FLAG_COMPRESSED == 0
        {
            if let Err(e) = pool.write_ec_object_from_slice_version(
                b_id,
                key,
                ec_vid,
                &stored_bytes,
                etag_hi,
                etag_lo,
                final_etag_hex.clone(),
                0,
                created_ns,
                flags,
                vol_offset,
            ) {
                state
                    .rollback_orphan_ec_needle(b_id, key, stamp, old_info.is_some(), created_ns)
                    .await;
                return Ok(crate::s3_api::service_unavailable_response(
                    key,
                    &format!("could not stripe object across pool drives: {}", e),
                ));
            }
        } else if ec_vid.is_none() || ec_vid.as_deref() == Some("null") {
            pool.delete_ec_object_version(b_id, key, ec_vid.as_deref(), created_ns);
        }
    }
    state.hook("put_stored", key);
    let buf_cksum_ref = buf_cksum_out.as_ref().map(|(a, v)| (*a, v.as_str()));
    let mut committed_vid_u64 = 0u64;
    let mut answer = if let Some((extra, ts)) = stamp {
        match finish_version_put(
            &state,
            b_id,
            key,
            ts,
            flags,
            vol_offset,
            payload_len,
            etag_hi,
            etag_lo,
            0,
            reservation,
            crate::events::CommitKind::Put,
            &final_etag_hex,
            late.is_none(),
        ) {
            Ok(vid) => {
                if extra & crate::meta_index::FLAG_NULL_ID == 0 {
                    committed_vid_u64 = ts;
                }
                let resp_vid = (extra & crate::meta_index::FLAG_NULL_ID == 0).then_some(vid.as_str());
                let exp = crate::lifecycle::expiration_header_for_attrs(&state, b_id, key, payload_len, &buf_attrs_map, created_ns);
                with_expiration(put_ok_response(&final_etag_hex, resp_vid, buf_cksum_ref, buf_sse_attr.as_ref()), exp)
            }
            Err(r) => r,
        }
    } else {
        let resp = finish_put(&state, b_id, bucket, key, old_info, vol_offset, payload_len, etag_hi, etag_lo, flags, &final_etag_hex, created_ns, buf_cksum_ref, buf_sse_attr.as_ref(), reservation, late.is_none());
        let exp = crate::lifecycle::expiration_header_for_attrs(&state, b_id, key, payload_len, &buf_attrs_map, created_ns);
        with_expiration(resp, exp)
    };
    if late.is_none() && answer.status() == StatusCode::OK {
        if let Some(ref sha_hex) = buf_plain_sha256 {
            let (vol_id, local_off, crc) = match state.needle_provenance(b_id, vol_offset) {
                Ok(p) => p,
                Err(e) => {
                    return Ok(internal_error_response(
                        key,
                        &format!("could not read needle provenance for notary: {:?}", e),
                    ));
                }
            };
            match state.issue_object_notary_receipt_for_commit(
                b_id,
                bucket,
                key,
                committed_vid_u64,
                sha_hex,
                payload_len,
                &buf_attrs_map,
                vol_id,
                local_off,
                crc,
            ) {
                Ok(hdrs) => {
                    for (k, v) in hdrs {
                        if let Ok(hv) = hyper::header::HeaderValue::from_str(&v) {
                            answer.headers_mut().insert(k, hv);
                        }
                    }
                }
                Err(e) => {
                    return Ok(internal_error_response(
                        key,
                        &format!("object committed on disk, but WORM notary receipt failed: {}", e),
                    ));
                }
            }
        }
    }
    Ok(after_late_failure(key, late, answer))
}

#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
pub async fn get_or_head_object(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    key: &str,
    query_map: &HashMap<String, String>,
    headers: &HeaderMap,
    is_head: bool,
    is_anon_with_auth: bool,
    allow_sendfile: bool,
) -> Result<Response<ResponseBody>, hyper::Error> {
    #[cfg(not(target_os = "linux"))]
    let _ = allow_sendfile;
    let read_sse_key = match crate::sse::parse_read_sse_headers(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, is_head)),
    };
    let overrides = match ResponseOverrides::from_query(query_map, key, is_anon_with_auth) {
        Ok(ov) => ov,
        Err(resp) => return Ok(resp),
    };
    let part_num = match query_map.get("partNumber") {
        Some(s) => match s.parse::<u32>() {
            Ok(n) if (1..=10_000).contains(&n) => Some(n),
            _ => {
                let body = if is_head {
                    empty_body()
                } else {
                    full_body(Bytes::from(s3_error_xml("InvalidArgument", "Part number must be an integer between 1 and 10000, inclusive", key, "req-get-part")))
                };
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(body)
                    .or_500());
            }
        },
        None => None,
    };
    if part_num.is_some() && headers.contains_key("Range") {
        let body = if is_head {
            empty_body()
        } else {
            full_body(Bytes::from(s3_error_xml("InvalidRequest", "Cannot specify both Range header and partNumber query parameter", key, "req-get-part")))
        };
        return Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header(CONTENT_TYPE, "application/xml")
            .body(body)
            .or_500());
    }
    let vid = query_map.get("versionId").map(|s| s.as_str());
    if vid.is_some() || state.versions.read().has(b_id, key) {
        let range = headers.get("Range").and_then(|v| v.to_str().ok());
        return Ok(version_get_response(&state, b_id, bucket, key, vid, is_head, range, part_num, headers, &overrides, allow_sendfile).await);
    }
    let (meta, is_multipart) = {
        let engine = state.engine.read();
        let m = match engine.get_object(b_id, key.as_bytes()) {
            Ok(m) => m,
            Err(crate::meta_index::ERR_SPILL) => {
                if is_head {
                    return Ok(Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .header(CONTENT_LENGTH, "0")
                        .body(empty_body())
                        .or_500());
                }
                return Ok(internal_error_response(
                    key,
                    "Metadata index read failed while locating object.",
                ));
            }
            Err(_) => {
                if precondition(headers, None, false) == PreconditionOutcome::PreconditionFailed {
                    return Ok(precondition_failure_response(PreconditionOutcome::PreconditionFailed, None, key, is_head));
                }
                let body = if is_head {
                    empty_body()
                } else {
                    let xml = s3_error_xml("NoSuchKey", "The specified key does not exist.", key, "req-get-obj");
                    full_body(Bytes::from(xml))
                };
                return Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header(CONTENT_TYPE, "application/xml")
                    .header("x-amz-delete-marker", "false")
                    .body(body)
                    .or_500());
            }
        };
        let flags = unpack_flags(m.bucket_flags);
        (m, flags & AWAN_FLAG_MULTIPART != 0)
    };
    let view = match state.object_view_for(b_id, key, 0, meta.vol_offset, unpack_flags(meta.bucket_flags)) {
        Ok(v) => v,
        Err(e) => {
            return Ok(internal_error_maybe_head(
                key,
                &format!("could not read the object's attributes: {:?}", e),
                is_head,
            ));
        }
    };
    let tag_count = view.attrs.tag_count();
    let is_compressed = unpack_flags(meta.bucket_flags) & crate::meta_index::FLAG_COMPRESSED != 0;
    let cksum_mode = checksum_mode_enabled(headers);

    let has_precondition = headers.contains_key("if-match")
        || headers.contains_key("if-unmodified-since")
        || headers.contains_key("if-none-match")
        || headers.contains_key("if-modified-since");
    let stored_sse = match view.attrs.sse() {
        Ok(s) => s,
        Err(e) => {
            return Ok(internal_error_maybe_head(
                key,
                &format!("could not decode SSE attribute: {:?}", e),
                is_head,
            ));
        }
    };
    let mp_part_extents = if let Some(pn) = part_num {
        if is_multipart {
            let extents = match state.multipart.get_completed_extents(b_id, key) {
                Some(e) => e,
                None => {
                    return Ok(internal_error_maybe_head(
                        key,
                        "the multipart object's part list is missing",
                        is_head,
                    ));
                }
            };
            let parts_count = extents.len();
            if (pn as usize) > parts_count {
                let body = if is_head {
                    empty_body()
                } else {
                    full_body(Bytes::from(s3_error_xml("InvalidPart", "The requested part number is not valid.", key, "req-get-part")))
                };
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(body)
                    .or_500());
            }
            Some(extents)
        } else if pn > 1 {
            let body = if is_head {
                empty_body()
            } else {
                full_body(Bytes::from(s3_error_xml("InvalidPart", "The requested part number is not valid.", key, "req-get-part")))
            };
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(body)
                .or_500());
        } else {
            None
        }
    } else {
        None
    };

    let obj_ctx = crate::sse::SseObjectContext::new(b_id, key, 0);
    let kms_provider = state.kms_provider();
    let sse_dek = match crate::kms::authorize_read_sse_async(
        stored_sse.as_ref(),
        read_sse_key.as_ref(),
        state.sse_master_key.as_deref(),
        kms_provider.as_ref(),
        &state.kms_metrics,
        &obj_ctx,
        is_head,
    )
    .await
    {
        Ok(d) => d,
        Err(e) => return Ok(sse_error_response(e, key, is_head)),
    };

    let has_if_range = headers.contains_key("if-range");
    let facts_opt = if has_precondition || has_if_range {
        Some(ObjectFacts {
            etag: format_object_etag(meta.etag_hi, meta.etag_lo, is_multipart, unpack_part_count(meta.bucket_flags)),
            last_modified_secs: last_modified_secs_from_ms(meta.created_at),
        })
    } else {
        None
    };
    if has_precondition {
        if let Some(facts) = facts_opt.as_ref() {
            match precondition(headers, Some(facts), false) {
                PreconditionOutcome::Proceed => {}
                outcome => return Ok(precondition_failure_response(outcome, Some(facts), key, is_head)),
            }
        }
    }
    let etag_val = etag_header_value(meta.etag_hi, meta.etag_lo, is_multipart, unpack_part_count(meta.bucket_flags));
    let exp_hdr = crate::lifecycle::expiration_header_for_attrs(
        &state,
        b_id,
        key,
        meta.size,
        &view.attrs,
        meta.created_at.saturating_mul(1_000_000),
    );

    if let (Some(pn), Some(extents)) = (part_num, mp_part_extents) {
        let parts_count = extents.len();
        let ext = &extents[(pn - 1) as usize];
        let actual_pn = crate::sse::part_number_from_staged_path(ext.staged_path.as_deref(), pn);
        let body = if is_head {
            empty_body()
        } else if let Some(dek) = sse_dek {
            let Some(sse_attr) = stored_sse.as_ref() else {
                return Ok(internal_error_maybe_head(
                    key,
                    "a data key was resolved for an object without SSE",
                    is_head,
                ));
            };
            if meta.size > VERIFY_WHILE_SENDING_MIN {
                match state.encrypted_part_body(
                    b_id,
                    key,
                    0,
                    format!("{}/{} part {}", bucket, key, pn),
                    ext,
                    actual_pn,
                    sse_attr,
                    dek,
                ) {
                    Ok(b) => b.boxed(),
                    Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
                }
            } else {
                let b = match state.read_encrypted_part_bytes(b_id, key, 0, ext, actual_pn, sse_attr, &dek) {
                    Ok(b) => b,
                    Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
                };
                full_body(b.slice(..(ext.part_size as usize).min(b.len())))
            }
        } else if meta.size > VERIFY_WHILE_SENDING_MIN {
            // A part of a large object is read from its file, not its mapping (#155
            // requirement 5), whatever the part's own size.
            match state.multipart_body(b_id, format!("{}/{} part {}", bucket, key, pn), &extents, ext.cumulative_end - ext.part_size, ext.part_size, true) {
                Ok(b) => b.boxed(),
                Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
            }
        } else {
            let b = match state.part_bytes(b_id, ext) {
                Ok(b) => b,
                Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
            };
            full_body(b.slice(..(ext.part_size as usize).min(b.len())))
        };
        return Ok(with_sse_headers(with_expiration_header(with_part_checksum_headers(
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, view.content_type())
                .header(ETAG, etag_val)
                .header(ACCEPT_RANGES, "bytes")
                .header("x-amz-mp-parts-count", u64_header_value(parts_count as u64))
                .header(CONTENT_LENGTH, u64_header_value(ext.part_size))
                .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)),
            &view.attrs,
            ext.checksum.as_ref(),
        ), exp_hdr.as_deref()), stored_sse.as_ref())
        .body(body)
        .or_500());
    }

    let range_hdr = if has_if_range
        && facts_opt
            .as_ref()
            .is_some_and(|f| !crate::precondition::if_range_matches(headers, f))
    {
        None
    } else {
        headers.get("Range").and_then(|v| v.to_str().ok())
    };
    let range_res = range_hdr.map(|h| parse_range_header(h, meta.size));

    if let Some(range_opt) = range_res {
        match range_opt {
            Ok(Some(range)) => {
                if let Some(dek) = sse_dek {
                    let Some(sse_attr) = stored_sse.as_ref() else {
                        return Ok(internal_error_maybe_head(
                            key,
                            "a data key was resolved for an object without SSE",
                            is_head,
                        ));
                    };
                    let len = range.end - range.start + 1;
                    let body = if is_head {
                        empty_body()
                    } else if meta.size > VERIFY_WHILE_SENDING_MIN {
                        let what = format!("{}/{}", bucket, key);
                        let b = if is_multipart {
                            match state.multipart.get_completed_extents(b_id, key) {
                                Some(extents) => state.encrypted_multipart_body(
                                    b_id,
                                    key,
                                    0,
                                    what,
                                    &extents,
                                    sse_attr,
                                    dek,
                                    range.start,
                                    len,
                                ),
                                None => return Ok(internal_error_response(key, "the multipart object's part list is missing")),
                            }
                        } else {
                            state.encrypted_single_body(b_id, key, 0, what, meta.vol_offset, sse_attr, dek, range.start, len)
                        };
                        match b {
                            Ok(b) => b.boxed(),
                            Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
                        }
                    } else {
                        let flags = unpack_flags(meta.bucket_flags);
                        match state.read_encrypted_object_range(b_id, key, 0, meta.vol_offset, flags, sse_attr, &dek, range.start, len) {
                            Ok(b) => full_body(b),
                            Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
                        }
                    };
                    return Ok(with_sse_headers(with_expiration_header(with_tagging_count(Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .with_object_metadata(&view, &overrides)
                        .header(ETAG, etag_val)
                        .header(ACCEPT_RANGES, "bytes")
                        .header(CONTENT_RANGE, format!("bytes {}-{}/{}", range.start, range.end, meta.size))
                        .header(CONTENT_LENGTH, u64_header_value(len))
                        .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), tag_count), exp_hdr.as_deref()), stored_sse.as_ref())
                        .body(body)
                        .or_500());
                }
                if !is_head {
                    if let Some(ref pool) = state.pool {
                        if pool
                            .get_ec_record_version(b_id, key, None)
                            .is_some_and(|rec| rec.vol_offset == meta.vol_offset || state.volume_for(meta.vol_offset).is_err())
                        {
                            let len = range.end - range.start + 1;
                            let body = match state.ec_range_body(pool, b_id, key, None, range.start, len) {
                                Ok(Some(b)) => b,
                                Ok(None) => return Ok(crate::s3_api::service_unavailable_response(key, "erasure-coded object metadata missing")),
                                Err(e) => return Ok(crate::s3_api::service_unavailable_response(key, &format!("could not reconstruct erasure-coded range: {}", e))),
                            };
                            return Ok(with_expiration_header(with_tagging_count(Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .with_object_metadata(&view, &overrides)
                                .header(ETAG, etag_val)
                                .header(ACCEPT_RANGES, "bytes")
                                .header(CONTENT_RANGE, format!("bytes {}-{}/{}", range.start, range.end, meta.size))
                                .header(CONTENT_LENGTH, u64_header_value(len))
                                .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), tag_count), exp_hdr.as_deref())
                                .body(body)
                                .or_500());
                        }
                    }
                }
                #[cfg(target_os = "linux")]
                if allow_sendfile && !is_head && !is_compressed && stored_sse.is_none() && meta.size > VERIFY_WHILE_SENDING_MIN {
                    let len = range.end - range.start + 1;
                    let what = format!("{}/{}", bucket, key);
                    let spec_res = if is_multipart {
                        match state.multipart.get_completed_extents(b_id, key) {
                            Some(extents) => state.try_multipart_sendfile_spec(b_id, &what, &extents, range.start, len, true),
                            None => return Ok(internal_error_response(key, "the multipart object's part list is missing")),
                        }
                    } else {
                        state.try_sendfile_spec(b_id, &what, meta.vol_offset, meta.size, range.start, len, true)
                    };
                    match spec_res {
                        Ok(Some(spec)) => {
                            let mut resp = with_expiration_header(
                                with_tagging_count(
                                    Response::builder()
                                        .status(StatusCode::PARTIAL_CONTENT)
                                        .with_object_metadata(&view, &overrides)
                                        .header(ETAG, etag_val)
                                        .header(ACCEPT_RANGES, "bytes")
                                        .header(CONTENT_RANGE, format!("bytes {}-{}/{}", range.start, range.end, meta.size))
                                        .header(CONTENT_LENGTH, u64_header_value(len))
                                        .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)),
                                    tag_count,
                                ),
                                exp_hdr.as_deref(),
                            )
                            .body(empty_body())
                            .or_500();
                            resp.extensions_mut().insert(spec);
                            return Ok(resp);
                        }
                        Ok(None) => {}
                        Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
                    }
                }
                if !is_head && !is_compressed && meta.size > VERIFY_WHILE_SENDING_MIN {
                    let len = range.end - range.start + 1;
                    let what = format!("{}/{}", bucket, key);
                    let body = if is_multipart {
                        // Parts read from their files, not their mappings (#155 requirement 5).
                        match state.multipart.get_completed_extents(b_id, key) {
                            Some(extents) => state.multipart_body(b_id, what, &extents, range.start, len, false),
                            None => return Ok(internal_error_response(key, "the multipart object's part list is missing")),
                        }
                    } else {
                        state.large_payload_body(b_id, what, meta.vol_offset, meta.size, range.start, len, false)
                    };
                    let body = match body {
                        Ok(b) => b,
                        Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
                    };
                    return Ok(with_expiration_header(with_tagging_count(Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .with_object_metadata(&view, &overrides)
                        .header(ETAG, etag_val)
                        .header(ACCEPT_RANGES, "bytes")
                        .header(CONTENT_RANGE, format!("bytes {}-{}/{}", range.start, range.end, meta.size))
                        .header(CONTENT_LENGTH, u64_header_value(len))
                        .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), tag_count), exp_hdr.as_deref())
                        .body(body.boxed())
                        .or_500());
                }
                let sub_bytes = if is_head {
                    Bytes::new()
                } else if is_multipart {
                    if let Some(extents) = state.multipart.get_completed_extents(b_id, key) {
                        let mut part_start = 0u64;
                        let mut single_extent_slice = None;
                        for ext in &extents {
                            let part_end = ext.cumulative_end;
                            if range.start >= part_start && range.end < part_end {
                                let offset_in_part = (range.start - part_start) as usize;
                                let slice_len = (range.end - range.start + 1) as usize;
                                if let Some(ref path) = ext.staged_path {
                                    if let Ok(mmap) = state.multipart.get_or_mmap_part(path) {
                                        if offset_in_part + slice_len <= mmap.len() {
                                            let full_bytes = Bytes::from_owner(crate::volume::MmapOwner(mmap));
                                            single_extent_slice = Some(full_bytes.slice(offset_in_part..offset_in_part + slice_len));
                                            break;
                                        }
                                    }
                                }
                            }
                            part_start = part_end;
                        }

                        if let Some(slice) = single_extent_slice {
                            slice
                        } else {
                            let mut chunks = std::collections::VecDeque::new();
                            let mut p_start = 0u64;
                            for ext in extents {
                                let p_end = ext.cumulative_end;
                                if p_end > range.start && p_start <= range.end {
                                    let chunk = match state.part_bytes(b_id, &ext) {
                                        Ok(b) => b,
                                        Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
                                    };
                                    let s_start = range.start.saturating_sub(p_start) as usize;
                                    let s_end = (((range.end + 1).min(p_end) - p_start) as usize).min(chunk.len());
                                    if s_start < s_end {
                                        chunks.push_back(chunk.slice(s_start..s_end));
                                    }
                                }
                                p_start = p_end;
                            }
                            if chunks.iter().map(|c| c.len() as u64).sum::<u64>() != range.end - range.start + 1 {
                                return Ok(internal_error_response(key, "a part of the object is missing"));
                            }
                            return Ok(with_expiration_header(with_tagging_count(Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .with_object_metadata(&view, &overrides)
                                .header(ETAG, etag_val)
                                .header(ACCEPT_RANGES, "bytes")
                                .header(CONTENT_RANGE, format!("bytes {}-{}/{}", range.start, range.end, meta.size))
                                .header(CONTENT_LENGTH, u64_header_value(range.end - range.start + 1))
                                .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), tag_count), exp_hdr.as_deref())
                                .body(ChunksBody(chunks).boxed())
                                .or_500());
                        }
                    } else {
                        return Ok(internal_error_response(key, "the multipart object's part list is missing"));
                    }
                } else if is_compressed {
                    match state.load_compressed_range(b_id, meta.vol_offset, meta.size, range.start, range.end) {
                        Ok(b) => b,
                        Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
                    }
                } else {
                    // A large ranged GET streamed above (`large_payload_body`); only a HEAD reaches here
                    // with a large object, and it sends no body, so nothing is read (#612).
                    let loaded = if meta.size > VERIFY_WHILE_SENDING_MIN && is_head {
                        Ok(Bytes::new())
                    } else if meta.size > VERIFY_WHILE_SENDING_MIN {
                        state.load_payload_unverified(b_id, meta.vol_offset, meta.size as usize).map(|(b, _)| b)
                    } else {
                        state.load_payload_for_bucket_key(b_id, bucket, key, meta.vol_offset, meta.size as usize)
                    };
                    let full = match loaded {
                        Ok(b) => b,
                        Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
                    };
                    let start = range.start as usize;
                    let end = range.end as usize;
                    if start < full.len() {
                        full.slice(start..(end + 1).min(full.len()))
                    } else {
                        Bytes::new()
                    }
                };
                let content_range = format!("bytes {}-{}/{}", range.start, range.end, meta.size);
                let body = if is_head { empty_body() } else { full_body(sub_bytes) };

                return Ok(with_sse_headers(with_expiration_header(with_tagging_count(Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .with_object_metadata(&view, &overrides)
                    .header(ETAG, etag_val)
                    .header(ACCEPT_RANGES, "bytes")
                    .header(CONTENT_RANGE, content_range)
                    .header(CONTENT_LENGTH, u64_header_value(range.end - range.start + 1))
                    .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), tag_count), exp_hdr.as_deref()), stored_sse.as_ref())
                    .body(body)
                    .or_500());
            }
            Err(()) => {
                let xml = s3_error_xml("InvalidRange", "The requested range cannot be satisfied.", key, "req-range-err");
                let body = if is_head { empty_body() } else { full_body(Bytes::from(xml)) };
                return Ok(Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(CONTENT_RANGE, format!("bytes */{}", meta.size))
                    .body(body)
                    .or_500());
            }
            Ok(None) => {}
        }
    }

    if let Some(dek) = sse_dek {
        let Some(sse_attr) = stored_sse.as_ref() else {
            return Ok(internal_error_maybe_head(
                key,
                "a data key was resolved for an object without SSE",
                is_head,
            ));
        };
        let body = if is_head {
            empty_body()
        } else if meta.size > VERIFY_WHILE_SENDING_MIN {
            let what = format!("{}/{}", bucket, key);
            let b = if is_multipart {
                match state.multipart.get_completed_extents(b_id, key) {
                    Some(extents) => state.encrypted_multipart_body(
                        b_id,
                        key,
                        0,
                        what,
                        &extents,
                        sse_attr,
                        dek,
                        0,
                        meta.size,
                    ),
                    None => return Ok(internal_error_response(key, "the multipart object's part list is missing")),
                }
            } else {
                state.encrypted_single_body(b_id, key, 0, what, meta.vol_offset, sse_attr, dek, 0, meta.size)
            };
            match b {
                Ok(b) => b.boxed(),
                Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
            }
        } else {
            let flags = unpack_flags(meta.bucket_flags);
            match state.read_encrypted_object_bytes(b_id, key, 0, meta.vol_offset, meta.size, flags, sse_attr, &dek) {
                Ok(b) => full_body(b),
                Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
            }
        };
        return Ok(with_sse_headers(with_expiration_header(with_tagging_count(with_checksum_headers(Response::builder()
            .status(StatusCode::OK)
            .with_object_metadata(&view, &overrides)
            .header(ETAG, etag_val)
            .header(ACCEPT_RANGES, "bytes")
            .header(CONTENT_LENGTH, u64_header_value(meta.size))
            .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), &view.attrs, cksum_mode), tag_count), exp_hdr.as_deref()), stored_sse.as_ref())
            .body(body)
            .or_500());
    }

    if !is_head {
        if let Some(ref pool) = state.pool {
            if pool
                .get_ec_record_version(b_id, key, None)
                .is_some_and(|rec| rec.vol_offset == meta.vol_offset || state.volume_for(meta.vol_offset).is_err())
            {
                let body = match state.ec_range_body(pool, b_id, key, None, 0, meta.size) {
                    Ok(Some(b)) => b,
                    Ok(None) => return Ok(crate::s3_api::service_unavailable_response(key, "erasure-coded object metadata missing")),
                    Err(e) => return Ok(crate::s3_api::service_unavailable_response(key, &format!("could not reconstruct erasure-coded object: {}", e))),
                };
                return Ok(with_expiration_header(with_tagging_count(with_checksum_headers(Response::builder()
                    .status(StatusCode::OK)
                    .with_object_metadata(&view, &overrides)
                    .header(ETAG, etag_val)
                    .header(ACCEPT_RANGES, "bytes")
                    .header(CONTENT_LENGTH, u64_header_value(meta.size))
                    .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), &view.attrs, cksum_mode), tag_count), exp_hdr.as_deref())
                    .body(body)
                    .or_500());
            }
        }
    }

    if is_multipart && !is_head {
        let extents = match state.multipart.get_completed_extents(b_id, key) {
            Some(e) => e,
            None => return Ok(internal_error_response(key, "the multipart object's part list is missing")),
        };
        #[cfg(target_os = "linux")]
        if allow_sendfile && !is_compressed && stored_sse.is_none() && meta.size > VERIFY_WHILE_SENDING_MIN {
            let what = format!("{}/{}", bucket, key);
            match state.try_multipart_sendfile_spec(b_id, &what, &extents, 0, meta.size, false) {
                Ok(Some(spec)) => {
                    let mut resp = with_expiration_header(
                        with_tagging_count(
                            with_checksum_headers(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .with_object_metadata(&view, &overrides)
                                    .header(ETAG, etag_val)
                                    .header(ACCEPT_RANGES, "bytes")
                                    .header(CONTENT_LENGTH, u64_header_value(meta.size))
                                    .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)),
                                &view.attrs,
                                cksum_mode,
                            ),
                            tag_count,
                        ),
                        exp_hdr.as_deref(),
                    )
                    .body(empty_body())
                    .or_500();
                    resp.extensions_mut().insert(spec);
                    return Ok(resp);
                }
                Ok(None) => {}
                Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
            }
        }
        if meta.size > VERIFY_WHILE_SENDING_MIN {
            // Parts read from their files, not their mappings (#155 requirement 5).
            let body = match state.multipart_body(b_id, format!("{}/{}", bucket, key), &extents, 0, meta.size, true) {
                Ok(b) => b,
                Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
            };
            return Ok(with_expiration_header(with_tagging_count(with_checksum_headers(Response::builder()
                .status(StatusCode::OK)
                .with_object_metadata(&view, &overrides)
                .header(ETAG, etag_val)
                .header(ACCEPT_RANGES, "bytes")
                .header(CONTENT_LENGTH, u64_header_value(meta.size))
                .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), &view.attrs, cksum_mode), tag_count), exp_hdr.as_deref())
                .body(body.boxed())
                .or_500());
        }
        let mut chunks = std::collections::VecDeque::with_capacity(extents.len());
        for ext in extents {
            let chunk = match state.part_bytes(b_id, &ext) {
                Ok(b) => b,
                Err(e) => return Ok(internal_error_response(key, &format!("could not read a part: {:?}", e))),
            };
            let n = (ext.part_size as usize).min(chunk.len());
            chunks.push_back(chunk.slice(..n));
        }
        if chunks.iter().map(|c| c.len() as u64).sum::<u64>() != meta.size {
            return Ok(internal_error_response(key, "a part of the object is missing"));
        }
        return Ok(with_expiration_header(with_tagging_count(with_checksum_headers(Response::builder()
            .status(StatusCode::OK)
            .with_object_metadata(&view, &overrides)
            .header(ETAG, etag_val)
            .header(ACCEPT_RANGES, "bytes")
            .header(CONTENT_LENGTH, u64_header_value(meta.size))
            .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), &view.attrs, cksum_mode), tag_count), exp_hdr.as_deref())
            .body(ChunksBody(chunks).boxed())
            .or_500());
    }

    #[cfg(target_os = "linux")]
    if allow_sendfile && !is_head && !is_compressed && !is_multipart && stored_sse.is_none() && meta.size > VERIFY_WHILE_SENDING_MIN {
        let what = format!("{}/{}", bucket, key);
        match state.try_sendfile_spec(b_id, &what, meta.vol_offset, meta.size, 0, meta.size, false) {
            Ok(Some(spec)) => {
                let mut resp = with_expiration_header(
                    with_tagging_count(
                        with_checksum_headers(
                            Response::builder()
                                .status(StatusCode::OK)
                                .with_object_metadata(&view, &overrides)
                                .header(ETAG, etag_val)
                                .header(ACCEPT_RANGES, "bytes")
                                .header(CONTENT_LENGTH, u64_header_value(meta.size))
                                .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)),
                            &view.attrs,
                            cksum_mode,
                        ),
                        tag_count,
                    ),
                    exp_hdr.as_deref(),
                )
                .body(empty_body())
                .or_500();
                resp.extensions_mut().insert(spec);
                return Ok(resp);
            }
            Ok(None) => {}
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
        }
    }

    if !is_head && !is_compressed && meta.size > VERIFY_WHILE_SENDING_MIN {
        let body = match state.large_payload_body(
            b_id,
            format!("{}/{}", bucket, key),
            meta.vol_offset,
            meta.size,
            0,
            meta.size,
            true,
        ) {
            Ok(b) => b,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the object: {:?}", e))),
        };
        return Ok(with_expiration_header(with_tagging_count(with_checksum_headers(Response::builder()
            .status(StatusCode::OK)
            .with_object_metadata(&view, &overrides)
            .header(ETAG, etag_val)
            .header(ACCEPT_RANGES, "bytes")
            .header(CONTENT_LENGTH, u64_header_value(meta.size))
            .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), &view.attrs, cksum_mode), tag_count), exp_hdr.as_deref())
            .body(body.boxed())
            .or_500());
    }

    let payload = if is_head {
        Bytes::new()
    } else if !is_compressed {
        if let Some(cached) = state.try_cached_payload(b_id, meta.vol_offset, meta.size as usize) {
            cached
        } else {
            let single_flight_key = format!("{}/{}/{}", bucket, key, meta.vol_offset);
            let state_for_read = Arc::clone(&state);
            match state
                .single_flight
                .try_execute_or_join(&single_flight_key, || async move {
                    state_for_read
                        .load_payload_for_bucket_key(b_id, bucket, key, meta.vol_offset, meta.size as usize)
                        .ok()
                })
                .await
            {
                Ok(b) => b,
                Err(_) => {
                    let mut resp = internal_error_response(
                        key,
                        "the object's bytes could not be read or failed verification",
                    );
                    if is_head {
                        *resp.body_mut() = empty_body();
                    }
                    return Ok(resp);
                }
            }
        }
    } else {
        let single_flight_key = format!("{}/{}/{}", bucket, key, meta.vol_offset);
        let state_for_read = Arc::clone(&state);
        match state
            .single_flight
            .try_execute_or_join(&single_flight_key, || async move {
                state_for_read.load_compressed(b_id, meta.vol_offset, meta.size).ok()
            })
            .await
        {
            Ok(b) => b,
            Err(_) => {
                let mut resp = internal_error_response(
                    key,
                    "the object's bytes could not be read or failed verification",
                );
                if is_head {
                    *resp.body_mut() = empty_body();
                }
                return Ok(resp);
            }
        }
    };

    if !is_head && payload.len() as u64 != meta.size {
        return Ok(internal_error_response(key, "the object's bytes could not be read or failed verification"));
    }
    let body = if is_head { empty_body() } else { full_body(payload) };
    Ok(with_sse_headers(with_expiration_header(with_tagging_count(with_checksum_headers(Response::builder()
        .status(StatusCode::OK)
        .with_object_metadata(&view, &overrides)
        .header(ETAG, etag_val)
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_LENGTH, u64_header_value(meta.size))
        .header(LAST_MODIFIED, http_date_ms_header_value(meta.created_at)), &view.attrs, cksum_mode), tag_count), exp_hdr.as_deref()), stored_sse.as_ref())
        .body(body)
        .or_500())
}

pub async fn delete_object(
    state: Arc<S3ServiceState>,
    b_id: u32,
    key: &str,
    query_map: &HashMap<String, String>,
    headers: &HeaderMap,
    bypass_governance: bool,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let conds = match parse_delete_conditions(headers) {
        Ok(c) => c,
        Err((code, msg)) => return Ok(bad_request(code, msg, key)),
    };
    if let Some(vid) = query_map.get("versionId") {
        let Some(id) = crate::versions::parse_id(vid) else {
            return Ok(no_such_version(key, false));
        };
        return Ok(match state.delete_version_conditional(b_id, key, id, &conds, bypass_governance).await {
            Ok(removed) => {
                let mut b = Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .header(CONTENT_LENGTH, "0")
                    .header("x-amz-version-id", vid.as_str());
                if removed.is_some_and(|v| v.marker) {
                    b = b.header("x-amz-delete-marker", "true");
                }
                b.body(empty_body()).or_500()
            }
            Err(crate::s3_api::DeleteError::PreconditionFailed(facts)) => {
                precondition_failure_response(PreconditionOutcome::PreconditionFailed, facts.as_ref(), key, false)
            }
            Err(crate::s3_api::DeleteError::AccessDenied) => {
                let xml = s3_error_xml("AccessDenied", "Access Denied", key, "req-lock");
                Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500()
            }
            Err(crate::s3_api::DeleteError::Internal(e)) => internal_error_response(key, &e),
        });
    }
    let marker = match state.delete_key_conditional(b_id, key, &conds).await {
        Ok(m) => m,
        Err(crate::s3_api::DeleteError::PreconditionFailed(facts)) => {
            return Ok(precondition_failure_response(
                PreconditionOutcome::PreconditionFailed,
                facts.as_ref(),
                key,
                false,
            ));
        }
        Err(crate::s3_api::DeleteError::AccessDenied) => {
            if state.has_security_audit() {
                let bucket_name = state.bucket_name_by_id(b_id);
                let ev = crate::security_audit::SecurityAuditEvent::new(
                    crate::security_audit::SecurityAuditCategory::ObjectLock,
                    "compliance_delete_refused",
                    crate::security_audit::SecurityAuditSeverity::Warning,
                    crate::security_audit::SecurityAuditOutcome::Denied,
                )
                .with_operation("DeleteObject")
                .with_bucket(bucket_name.as_deref())
                .with_key(Some(key))
                .with_http_status(403)
                .with_error_code("AccessDenied");
                state.emit_security_audit(ev, &[]);
            }
            let xml = s3_error_xml("AccessDenied", "Access Denied", key, "req-lock");
            return Ok(Response::builder()
                .status(StatusCode::FORBIDDEN)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        Err(crate::s3_api::DeleteError::Internal(e)) => return Ok(internal_error_response(key, &e)),
    };
    let mut b = Response::builder().status(StatusCode::NO_CONTENT).header(CONTENT_LENGTH, "0");
    if let Some(m) = marker {
        b = b.header("x-amz-delete-marker", "true").header("x-amz-version-id", m);
    }
    Ok(b.body(empty_body()).or_500())
}


/// Parsed `GetObjectAttributes` selection and pagination headers (#117, #447).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectAttributesQuery {
    pub want_etag: bool,
    pub want_checksum: bool,
    pub want_parts: bool,
    pub want_storage_class: bool,
    pub want_size: bool,
    pub max_parts: usize,
    pub part_marker: usize,
}

/// Parses `x-amz-object-attributes`, `x-amz-max-parts`, and `x-amz-part-number-marker` headers.
pub fn parse_object_attributes_headers(
    headers: &HeaderMap,
) -> Result<ObjectAttributesQuery, (&'static str, &'static str)> {
    let mut want_etag = false;
    let mut want_checksum = false;
    let mut want_parts = false;
    let mut want_storage_class = false;
    let mut want_size = false;
    let mut any_attr = false;

    for hdr_val in headers.get_all("x-amz-object-attributes") {
        let Ok(raw) = hdr_val.to_str() else {
            return Err(("InvalidArgument", "Invalid x-amz-object-attributes header."));
        };
        for token in raw.split(',').map(|t| t.trim()).filter(|t| !t.is_empty()) {
            any_attr = true;
            match token {
                "ETag" => want_etag = true,
                "Checksum" => want_checksum = true,
                "ObjectParts" => want_parts = true,
                "StorageClass" => want_storage_class = true,
                "ObjectSize" => want_size = true,
                _ => return Err(("InvalidArgument", "Unsupported x-amz-object-attributes value.")),
            }
        }
    }
    if !any_attr {
        return Err(("InvalidArgument", "Missing required x-amz-object-attributes header."));
    }

    let max_parts: usize = match headers.get("x-amz-max-parts").and_then(|v| v.to_str().ok()) {
        Some(s) => match s.trim().parse::<usize>() {
            Ok(n) if n > 0 => n.min(1000),
            _ => return Err(("InvalidArgument", "Invalid x-amz-max-parts header.")),
        },
        None => 1000,
    };
    let part_marker: usize = match headers.get("x-amz-part-number-marker").and_then(|v| v.to_str().ok()) {
        Some(s) => match s.trim().parse::<usize>() {
            Ok(n) => n,
            Err(_) => return Err(("InvalidArgument", "Invalid x-amz-part-number-marker header.")),
        },
        None => 0,
    };

    Ok(ObjectAttributesQuery {
        want_etag,
        want_checksum,
        want_parts,
        want_storage_class,
        want_size,
        max_parts,
        part_marker,
    })
}

pub async fn get_object_attributes(
    state: Arc<S3ServiceState>,
    b_id: u32,
    _bucket: &str,
    key: &str,
    query_map: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let read_sse_key = match crate::sse::parse_read_sse_headers(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let ObjectAttributesQuery {
        want_etag,
        want_checksum,
        want_parts,
        want_storage_class,
        want_size,
        max_parts,
        part_marker,
    } = match parse_object_attributes_headers(headers) {
        Ok(q) => q,
        Err((code, msg)) => return Ok(bad_request(code, msg, key)),
    };

    let vid = query_map.get("versionId").map(|s| s.as_str());
    let (target_vid, vol_offset, flags, size, etag_hi, etag_lo, part_count, last_mod_http, version_id_str) = if vid.is_some() || state.versions.read().has(b_id, key) {
        let id = match vid {
            Some(s) => match crate::versions::parse_id(s) {
                Some(i) => Some(i),
                None => return Ok(no_such_version(key, false)),
            },
            None => None,
        };
        let Some(v) = find_version(&state, b_id, key, id) else {
            if id.is_some() {
                return Ok(no_such_version(key, false));
            }
            let xml = s3_error_xml("NoSuchKey", "The specified key does not exist.", key, "req-get-attrs");
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        };
        if v.marker {
            let (status, code, msg) = if id.is_some() {
                (StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "The specified method is not allowed against a delete marker.")
            } else {
                (StatusCode::NOT_FOUND, "NoSuchKey", "The specified key does not exist.")
            };
            let xml = s3_error_xml(code, msg, key, "req-get-attrs");
            return Ok(Response::builder()
                .status(status)
                .header(CONTENT_TYPE, "application/xml")
                .header("x-amz-delete-marker", "true")
                .header("x-amz-version-id", v.id_string())
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        (v.id(), v.vol_offset, v.flags, v.size, v.etag_hi, v.etag_lo, v.part_count, crate::clock::format_http_date(v.modified), Some(v.id_string()))
    } else {
        let meta = {
            let engine = state.engine.read();
            match engine.get_object(b_id, key.as_bytes()) {
                Ok(m) => m,
                Err(crate::meta_index::ERR_SPILL) => {
                    return Ok(internal_error_response(
                        key,
                        "Metadata index read failed while locating object.",
                    ));
                }
                Err(_) => {
                    let xml = s3_error_xml("NoSuchKey", "The specified key does not exist.", key, "req-get-attrs");
                    return Ok(Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .header(CONTENT_TYPE, "application/xml")
                        .body(full_body(Bytes::from(xml)))
                        .or_500());
                }
            }
        };
        (0u64, meta.vol_offset, unpack_flags(meta.bucket_flags), meta.size, meta.etag_hi, meta.etag_lo, unpack_part_count(meta.bucket_flags), crate::clock::format_http_date_ms(meta.created_at), None)
    };

    let is_multipart = flags & AWAN_FLAG_MULTIPART != 0;
    let view = match state.object_view_for(b_id, key, target_vid, vol_offset, flags) {
        Ok(v) => v,
        Err(e) => return Ok(internal_error_response(key, &format!("could not read the object's attributes: {:?}", e))),
    };
    let stored_sse = match view.attrs.sse() {
        Ok(s) => s,
        Err(e) => return Ok(internal_error_response(key, &format!("could not decode SSE attribute: {:?}", e))),
    };
    let obj_ctx = crate::sse::SseObjectContext::new(b_id, key, target_vid);
    let kms_provider = state.kms_provider();
    if let Err(e) = crate::kms::authorize_read_sse_async(
        stored_sse.as_ref(),
        read_sse_key.as_ref(),
        state.sse_master_key.as_deref(),
        kms_provider.as_ref(),
        &state.kms_metrics,
        &obj_ctx,
        true,
    )
    .await
    {
        return Ok(sse_error_response(e, key, false));
    }

    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<GetObjectAttributesResponse xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n");
    if want_etag {
        let hex = md5_to_etag_hex(etag_hi, etag_lo);
        if is_multipart {
            xml.push_str(&format!("  <ETag>{}-{}</ETag>\n", hex, part_count));
        } else {
            xml.push_str(&format!("  <ETag>{}</ETag>\n", hex));
        }
    }
    if want_checksum {
        if let Some((alg, cksum_type, val)) = view.attrs.checksum() {
            xml.push_str("  <Checksum>\n");
            xml.push_str(&format!("    <{}>{}</{}>\n", alg.xml_name(), crate::xml::xml_escape(val), alg.xml_name()));
            xml.push_str(&format!("    <ChecksumType>{}</ChecksumType>\n", crate::xml::xml_escape(cksum_type)));
            xml.push_str("  </Checksum>\n");
        }
    }
    if want_parts && is_multipart {
        let part_sizes: Vec<u64> = if let Some(sizes) = view.attrs.part_sizes() {
            sizes
        } else if let Some(extents) = state.multipart.get_completed_extents(b_id, key) {
            extents.into_iter().map(|e| e.part_size).collect()
        } else {
            Vec::new()
        };
        let extents_opt = state.multipart.get_completed_extents(b_id, key);
        let total = part_sizes.len();
        type ListedVersionPart = (usize, u64, Option<(crate::checksum::ChecksumAlgorithm, String)>);
        let mut page: Vec<ListedVersionPart> = Vec::new();
        let mut has_more = false;
        for (idx, &psz) in part_sizes.iter().enumerate() {
            let p_num = idx + 1;
            if p_num <= part_marker {
                continue;
            }
            if page.len() < max_parts {
                let p_cksum = extents_opt
                    .as_ref()
                    .and_then(|exts| exts.get(idx))
                    .and_then(|e| e.checksum.clone());
                page.push((p_num, psz, p_cksum));
            } else {
                has_more = true;
                break;
            }
        }
        let next_marker = page.last().map(|(n, _, _)| *n).unwrap_or(part_marker);
        xml.push_str("  <ObjectParts>\n");
        xml.push_str(&format!("    <PartsCount>{}</PartsCount>\n", total));
        xml.push_str(&format!("    <PartNumberMarker>{}</PartNumberMarker>\n", part_marker));
        xml.push_str(&format!("    <NextPartNumberMarker>{}</NextPartNumberMarker>\n", next_marker));
        xml.push_str(&format!("    <MaxParts>{}</MaxParts>\n", max_parts));
        xml.push_str(&format!("    <IsTruncated>{}</IsTruncated>\n", has_more));
        for (p_num, p_size, p_cksum) in page {
            xml.push_str("    <Part>\n");
            xml.push_str(&format!("      <PartNumber>{}</PartNumber>\n", p_num));
            xml.push_str(&format!("      <Size>{}</Size>\n", p_size));
            if let Some((alg, val)) = p_cksum {
                xml.push_str(&format!("      <{}>{}</{}>\n", alg.xml_name(), crate::xml::xml_escape(&val), alg.xml_name()));
            }
            xml.push_str("    </Part>\n");
        }
        xml.push_str("  </ObjectParts>\n");
    }
    if want_storage_class {
        let sc = view.attrs.storage_class().unwrap_or("STANDARD");
        xml.push_str(&format!("  <StorageClass>{}</StorageClass>\n", crate::xml::xml_escape(sc)));
    }
    if want_size {
        xml.push_str(&format!("  <ObjectSize>{}</ObjectSize>\n", size));
    }
    xml.push_str("</GetObjectAttributesResponse>");

    let mut b = with_sse_headers(
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .header(LAST_MODIFIED, last_mod_http),
        stored_sse.as_ref(),
    );
    if let Some(vid_str) = version_id_str {
        b = b.header("x-amz-version-id", vid_str);
    }
    Ok(b.body(full_body(Bytes::from(xml))).or_500())
}