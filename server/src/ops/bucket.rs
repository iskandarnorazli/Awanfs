use super::OrInternalError;
use bytes::Bytes;
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE};
use hyper::{Response, StatusCode};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::meta_index::{
    unpack_flags, unpack_part_count, AWAN_ERR_BUCKET_NOT_EMPTY, AWAN_ERR_INVALID_ARG, AWAN_FLAG_MULTIPART,
};
use crate::s3_api::{
    bad_request, empty_body, full_body, internal_error_response, read_body_verified,
    s3_url_encode, ResponseBody, S3ServiceState, MAX_XML_BODY,
};
use crate::xml::{
    delete_objects_result_xml, list_objects_v1_xml, list_objects_v2_xml_full,
    list_versions_xml, location_constraint_xml, s3_error_xml, DeleteErrorItem, DeleteItemResult,
    ListV2, ListVersionsParams, S3ObjectEntry, VersionListing,
};

use super::object::{format_object_etag, null_version_of, version_etag};

/// One page of a listing.
struct ListPage {
    objects: Vec<(Vec<u8>, crate::meta_index::ObjectMeta)>,
    prefixes: Vec<Vec<u8>>,
    truncated: bool,
    /// Where the next page starts (exclusive), when truncated.
    next: Option<Vec<u8>>,
    /// The last key or common prefix on this page.
    last_name: Option<Vec<u8>>,
}

/// Lists up to `max` keys and common prefixes after `start`. With a delimiter, keys sharing
/// the part of the key up to the first delimiter after `prefix` collapse into one common prefix,
/// and the scan jumps past them (prefix + 0xFF, a byte no UTF-8 key contains).
fn list_page(state: &S3ServiceState, b_id: u32, prefix: &[u8], delimiter: &[u8], start: &[u8], max: usize) -> Result<ListPage, i32> {
    let mut page = ListPage { objects: Vec::new(), prefixes: Vec::new(), truncated: false, next: None, last_name: None };
    if max == 0 {
        return Ok(page);
    }
    let mut cursor = start.to_vec();
    'outer: loop {
        let batch = state.engine.read().try_list_keys(b_id, prefix, &cursor, 1000)?;
        if batch.is_empty() {
            break;
        }
        for (k, meta) in batch {
            let group = if delimiter.is_empty() {
                None
            } else {
                k[prefix.len()..].windows(delimiter.len()).position(|w| w == delimiter).map(|p| k[..prefix.len() + p + delimiter.len()].to_vec())
            };
            if page.objects.len() + page.prefixes.len() >= max {
                page.truncated = true;
                page.next = Some(cursor.clone());
                break 'outer;
            }
            match group {
                Some(cp) => {
                    let mut past = cp.clone();
                    past.push(0xFF);
                    if cp.as_slice() <= start {
                        // The marker was this common prefix (V1 NextMarker): already returned.
                        cursor = past;
                        continue 'outer;
                    }
                    page.last_name = Some(cp.clone());
                    if page.prefixes.last() != Some(&cp) {
                        page.prefixes.push(cp);
                    }
                    cursor = past;
                    continue 'outer;
                }
                None => {
                    cursor = k.clone();
                    page.last_name = Some(k.clone());
                    page.objects.push((k, meta));
                }
            }
        }
    }
    Ok(page)
}

pub fn encode_hex_token(b: &[u8]) -> String {
    b.iter().map(|x| format!("{:02x}", x)).collect()
}

pub fn decode_hex_token(t: &str) -> Option<Vec<u8>> {
    // Hex digits only: `u8::from_str_radix` also takes a leading `+` (#297).
    if !t.len().is_multiple_of(2) || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..t.len()).step_by(2).map(|i| u8::from_str_radix(t.get(i..i + 2)?, 16).ok()).collect()
}

fn parse_create_bucket_location(body: &[u8]) -> Result<Option<String>, &'static str> {
    let text = match std::str::from_utf8(body) {
        Ok(s) => s.trim(),
        Err(_) => return Err("MalformedXML"),
    };
    if text.is_empty() {
        return Ok(None);
    }
    let mut reader = quick_xml::Reader::from_str(text);
    let mut root_seen = false;
    let mut in_location = false;
    let mut text_buf = String::new();
    let mut location: Option<String> = None;
    loop {
        match reader.read_event() {
            Ok(quick_xml::events::Event::Start(e)) => {
                let name = e.local_name();
                if !root_seen {
                    if name.as_ref() != "CreateBucketConfiguration" {
                        return Err("MalformedXML");
                    }
                    root_seen = true;
                } else if name.as_ref() == "LocationConstraint" {
                    in_location = true;
                    text_buf.clear();
                }
            }
            Ok(quick_xml::events::Event::Empty(e)) => {
                let name = e.local_name();
                if !root_seen && name.as_ref() != "CreateBucketConfiguration" {
                    return Err("MalformedXML");
                }
                if name.as_ref() == "CreateBucketConfiguration" {
                    root_seen = true;
                }
            }
            Ok(quick_xml::events::Event::Text(e)) if in_location => {
                text_buf.push_str(e.as_ref());
            }
            Ok(quick_xml::events::Event::GeneralRef(e)) if in_location => {
                crate::request_xml::append_xml_general_ref(&mut text_buf, &e).map_err(|()| "MalformedXML")?;
            }
            Ok(quick_xml::events::Event::GeneralRef(e)) => {
                let mut tmp = String::new();
                crate::request_xml::append_xml_general_ref(&mut tmp, &e).map_err(|()| "MalformedXML")?;
            }
            Ok(quick_xml::events::Event::End(e)) => {
                if e.local_name().as_ref() == "LocationConstraint" {
                    let trimmed = text_buf.trim();
                    if !trimmed.is_empty() {
                        location = Some(trimmed.to_string());
                    }
                    text_buf.clear();
                    in_location = false;
                }
            }
            Ok(quick_xml::events::Event::Eof) => break,
            Err(_) => return Err("MalformedXML"),
            _ => {}
        }
    }
    if !root_seen {
        return Err("MalformedXML");
    }
    Ok(location)
}

pub async fn create_bucket(
    state: Arc<S3ServiceState>,
    bucket: &str,
    path: &str,
    headers: &hyper::HeaderMap,
    caller_owner: &str,
    iam: Option<&crate::iam::Iam>,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    if let Err(refusal) = crate::names::validate_bucket_name(bucket) {
        let xml = s3_error_xml(refusal.code, "The specified bucket is not valid.", bucket, "req-b-err");
        return Ok(Response::builder()
            .status(StatusCode::from_u16(refusal.status).unwrap_or(StatusCode::BAD_REQUEST))
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }

    let lock_requested = match crate::object_lock::parse_bucket_object_lock_header(headers) {
        Ok(b) => b,
        Err(refusal) => return Ok(refusal_response(refusal, bucket)),
    };

    let explicit_durability = match headers.get("x-awanfs-durability").and_then(|v| v.to_str().ok()) {
        Some(raw) => match crate::volume::Durability::parse(raw.trim()) {
            Some(crate::volume::Durability::Fast)
                if crate::profile::active() == crate::profile::Profile::Production =>
            {
                return Ok(bad_request(
                    "InvalidArgument",
                    "Durability mode 'fast' is forbidden under --profile production",
                    bucket,
                ));
            }
            Some(mode) => Some(mode),
            None => {
                return Ok(bad_request(
                    "InvalidArgument",
                    "Invalid x-awanfs-durability header: expected group, fast, or strict",
                    bucket,
                ));
            }
        },
        None => None,
    };

    let explicit_ownership = match headers.get("x-amz-object-ownership").and_then(|v| v.to_str().ok()) {
        Some(raw) => match crate::acl::parse_ownership_str(raw) {
            Some(o) => Some(o),
            None => return Ok(bad_request("InvalidArgument", "Invalid x-amz-object-ownership header", bucket)),
        },
        None => None,
    };
    let eff_ownership = explicit_ownership.unwrap_or(state.default_bucket_ownership);
    let eff_caller = if caller_owner.is_empty() { crate::iam::ROOT_ACCOUNT } else { caller_owner };
    let caller_acl_owner = crate::acl::owner_for_account(eff_caller, iam);
    let req_acl = match crate::acl::acl_from_headers(headers, &caller_acl_owner, None, iam) {
        Ok(a) => a,
        Err(r) => return Ok(refusal_response(r, bucket)),
    };
    if eff_ownership == crate::acl::BucketOwnership::BucketOwnerEnforced {
        let disallowed = match headers.get("x-amz-acl").and_then(|v| v.to_str().ok()) {
            Some(c) if c.trim() != "bucket-owner-full-control" && c.trim() != "private" => true,
            _ => crate::acl::has_grant_headers(headers),
        };
        if disallowed {
            return Ok(bad_request(
                "InvalidBucketAclWithObjectOwnership",
                "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting.",
                bucket,
            ));
        }
    }

    let (body_bytes, _body_guard) = match read_body_verified(&state.body_budget, &state.work, headers, body, MAX_XML_BODY, None, state.body_idle_timeout(), path).await? {
        Ok(b) => b,
        Err(resp) => return Ok(resp),
    };
    match parse_create_bucket_location(&body_bytes) {
        Ok(Some(loc)) if !loc.is_empty() && loc != state.region => {
            return Ok(bad_request(
                "InvalidLocationConstraint",
                "The specified location-constraint is not valid",
                bucket,
            ));
        }
        Ok(_) => {}
        Err(code) => {
            return Ok(bad_request(
                code,
                "The XML you provided was not well-formed or did not validate against our published schema.",
                bucket,
            ));
        }
    }

    let mut engine = state.engine.write();
    if let Ok(existing_id) = engine.lookup_bucket(bucket) {
        let existing_cfg = state.bucket_config_reader.load_bucket(existing_id);
        let existing_owner = existing_cfg
            .as_deref()
            .map(|c| c.effective_owner().to_string())
            .unwrap_or_else(|| "root".to_string());
        let same_owner = existing_owner == eff_caller;
        let existing_acp = existing_cfg
            .as_deref()
            .and_then(|c| c.acl())
            .unwrap_or_else(|| Arc::new(crate::acl::CannedAcl::Private.expand(&caller_acl_owner, None)));
        let want_acp = req_acl
            .clone()
            .unwrap_or_else(|| crate::acl::CannedAcl::Private.expand(&caller_acl_owner, None));
        let acl_matches = existing_acp.grants == want_acp.grants;
        let step = crate::fsm::bucket_step(
            crate::fsm::BucketState {
                status: crate::fsm::BucketStatus::Active,
                owner_id: 0,
                configs: 0,
            },
            crate::fsm::BucketEvent::Create {
                caller_id: if same_owner { 0 } else { 1 },
                is_us_east_1: state.region == "us-east-1" || state.region == "default",
                acl_matches,
            },
        );
        return match step {
            Ok(_) => Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, "0")
                .body(empty_body())
                .or_500()),
            Err(refusal) => {
                let msg = if refusal == crate::fsm::BUCKET_ALREADY_OWNED_BY_YOU {
                    "Your previous request to create the named bucket succeeded and you already own it."
                } else {
                    "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again."
                };
                let xml = s3_error_xml(refusal.code, msg, bucket, "req-b-err");
                Ok(Response::builder()
                    .status(StatusCode::from_u16(refusal.status).unwrap_or(StatusCode::CONFLICT))
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500())
            }
        };
    }

    match engine.create_bucket(bucket) {
        Ok(id) => {
            let created_ns = state.clock.now_ns();
            let mut created_in_manifest = false;
            let persist_res: Result<(), String> = (|| {
                {
                    let mut cfgs = state.bucket_configs.lock();
                    cfgs.apply_bucket_create(id, bucket, created_ns, caller_owner, "")
                        .map_err(|e| format!("apply_bucket_create: {}", e))?;
                    created_in_manifest = true;
                    if let Some(dur) = explicit_durability {
                        cfgs.put_config(
                            id,
                            crate::bucket_config::ConfigKind::Durability,
                            dur.as_str().as_bytes(),
                        )
                        .map_err(|e| format!("put_config durability: {}", e))?;
                    }
                    if let Some(own) = explicit_ownership {
                        let own_xml = crate::acl::render_ownership_xml(own);
                        cfgs.put_config(
                            id,
                            crate::bucket_config::ConfigKind::Ownership,
                            own_xml.as_bytes(),
                        )
                        .map_err(|e| format!("put_config ownership: {}", e))?;
                    }
                    if let Some(acp) = req_acl {
                        let acl_xml = crate::acl::render_acl_xml(&acp);
                        cfgs.put_config(
                            id,
                            crate::bucket_config::ConfigKind::Acl,
                            acl_xml.as_bytes(),
                        )
                        .map_err(|e| format!("put_config acl: {}", e))?;
                    }
                }
                if lock_requested {
                    state
                        .set_versioning(id, crate::versions::Versioning::Enabled)
                        .map_err(|e| format!("set_versioning: {:?}", e))?;
                    let default_lock_xml = crate::object_lock::lock_configuration_xml(&crate::object_lock::LockConfiguration {
                        enabled: true,
                        default_retention: None,
                    });
                    state
                        .bucket_configs
                        .lock()
                        .put_config(
                            id,
                            crate::bucket_config::ConfigKind::ObjectLock,
                            default_lock_xml.as_bytes(),
                        )
                        .map_err(|e| format!("put_config object_lock: {}", e))?;
                }
                Ok(())
            })();
            if let Err(err) = persist_res {
                let _ = engine.delete_bucket(id);
                state.versioning.write().remove(&id);
                if created_in_manifest {
                    let _ = state.bucket_configs.lock().apply_bucket_delete(id, bucket, true);
                }
                return Ok(internal_error_response(
                    bucket,
                    &format!("Failed to persist bucket configuration: {}", err),
                ));
            }
            state.bucket_created_ns.write().insert(id, created_ns);
            if let (Some(ref pool), Some(ref dir)) = (&state.pool, &state.data_dir) {
                pool.replicate_buckets_manifest(&dir.join("buckets.manifest"));
            }
            state.emit_bucket_config_event(id, bucket, "", crate::events::CommitKind::BucketCreate, 0);
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, "0")
                .body(empty_body())
                .or_500())
        }
        Err(crate::meta_index::ERR_CAPACITY) => {
            let xml = s3_error_xml(
                "TooManyBuckets",
                "You have attempted to create more buckets than allowed.",
                bucket,
                "req-b-err",
            );
            Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
        Err(AWAN_ERR_INVALID_ARG) => {
            let xml = s3_error_xml("InvalidBucketName", "The specified bucket is not valid.", bucket, "req-b-err");
            Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
        Err(_) => {
            let xml = s3_error_xml("InternalError", "Failed to create bucket", bucket, "req-b-err");
            Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn head_bucket(
    state: Arc<S3ServiceState>,
    b_id: u32,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let mode = state.bucket_durability(b_id);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_LENGTH, "0")
        .header("x-awanfs-durability", mode.as_str())
        .body(empty_body())
        .or_500())
}

pub async fn get_bucket_durability(
    state: Arc<S3ServiceState>,
    b_id: u32,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let (mode, explicit) = state.bucket_durability_with_source(b_id);
    let source = if explicit { "bucket" } else { "default" };
    let body = format!("{}\n", mode.as_str());
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(CONTENT_LENGTH, body.len().to_string())
        .header("x-awanfs-durability", mode.as_str())
        .header("x-awanfs-durability-source", source)
        .body(full_body(Bytes::from(body)))
        .or_500())
}

pub async fn put_bucket_durability(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    path: &str,
    headers: &hyper::HeaderMap,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let raw_bytes: Bytes = if let Some(h) = headers.get("x-awanfs-durability") {
        if let Err(resp) = read_body_verified(&state.body_budget, &state.work, headers, body, MAX_XML_BODY, None, state.body_idle_timeout(), path).await? {
            return Ok(resp);
        }
        Bytes::copy_from_slice(h.as_bytes())
    } else {
        match read_body_verified(&state.body_budget, &state.work, headers, body, MAX_XML_BODY, None, state.body_idle_timeout(), path).await? {
            Ok((b, _guard)) => b,
            Err(resp) => return Ok(resp),
        }
    };
    if raw_bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(bad_request(
            "InvalidArgument",
            "Missing durability mode: expected group, fast, or strict",
            bucket,
        ));
    }
    if crate::profile::active() == crate::profile::Profile::Production
        && std::str::from_utf8(&raw_bytes)
            .ok()
            .and_then(|s| crate::volume::Durability::parse(s.trim()))
            == Some(crate::volume::Durability::Fast)
    {
        return Ok(bad_request(
            "InvalidArgument",
            "Durability mode 'fast' is forbidden under --profile production",
            bucket,
        ));
    }
    let res = state.bucket_configs.lock().put_config(
        b_id,
        crate::bucket_config::ConfigKind::Durability,
        &raw_bytes,
    );
    match res {
        Ok(()) => {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "durability",
                crate::events::CommitKind::BucketConfig,
                raw_bytes.len() as u64,
            );
            let mode = state.bucket_durability(b_id);
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, "0")
                .header("x-awanfs-durability", mode.as_str())
                .header("x-awanfs-durability-source", "bucket")
                .body(empty_body())
                .or_500())
        }
        Err(e) => {
            let xml = s3_error_xml(e.code(), &e.to_string(), bucket, "req-dur-err");
            Ok(Response::builder()
                .status(StatusCode::from_u16(e.status()).unwrap_or(StatusCode::BAD_REQUEST))
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn delete_bucket_durability(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let res = state
        .bucket_configs
        .lock()
        .delete_config(b_id, crate::bucket_config::ConfigKind::Durability);
    match res {
        Ok(()) => {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "durability",
                crate::events::CommitKind::BucketConfig,
                0,
            );
            let mode = state.bucket_durability(b_id);
            Ok(Response::builder()
                .status(StatusCode::NO_CONTENT)
                .header(CONTENT_LENGTH, "0")
                .header("x-awanfs-durability", mode.as_str())
                .header("x-awanfs-durability-source", "default")
                .body(empty_body())
                .or_500())
        }
        Err(e) => {
            let xml = s3_error_xml(e.code(), &e.to_string(), bucket, "req-dur-err");
            Ok(Response::builder()
                .status(StatusCode::from_u16(e.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn get_bucket_website(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let cfg = state.bucket_config_reader.load_bucket(b_id);
    let parsed = cfg.as_ref().and_then(|c| c.get(crate::bucket_config::ConfigKind::Website));
    match parsed {
        Some(p) => {
            let body = match p
                .parsed
                .as_ref()
                .and_then(|a| a.downcast_ref::<crate::website::WebsiteConfig>())
            {
                Some(w) => Bytes::from(crate::website::website_xml(w)),
                None => p.raw.clone(),
            };
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(body))
                .or_500())
        }
        None => {
            let xml = s3_error_xml(
                "NoSuchWebsiteConfiguration",
                "The specified bucket does not have a website configuration",
                bucket,
                "req-website",
            );
            Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn put_bucket_website(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    path: &str,
    headers: &hyper::HeaderMap,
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
        return Ok(bad_request(
            "MalformedXML",
            "The XML you provided was not well-formed or did not validate against our published schema.",
            bucket,
        ));
    }
    let res = {
        let mut bc = state.bucket_configs.lock();
        let res = bc.put_config(b_id, crate::bucket_config::ConfigKind::Website, &body_bytes);
        if res.is_ok() {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "website",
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
            let xml = s3_error_xml(e.code(), &e.to_string(), bucket, "req-website");
            Ok(Response::builder()
                .status(StatusCode::from_u16(e.status()).unwrap_or(StatusCode::BAD_REQUEST))
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn delete_bucket_website(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let res = {
        let mut bc = state.bucket_configs.lock();
        let res = bc.delete_config(b_id, crate::bucket_config::ConfigKind::Website);
        if res.is_ok() {
            state.emit_bucket_config_event(
                b_id,
                bucket,
                "website",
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
            let xml = s3_error_xml(e.code(), &e.to_string(), bucket, "req-website");
            Ok(Response::builder()
                .status(StatusCode::from_u16(e.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn delete_bucket(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let mut engine = state.engine.write();
    if !state.versions.read().keys_of(b_id, "").is_empty() {
        let xml = s3_error_xml("BucketNotEmpty", "The bucket you tried to delete is not empty", bucket, "req-del-b");
        return Ok(Response::builder()
            .status(StatusCode::CONFLICT)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    match engine.buckets.get(&b_id) {
        None => {
            let xml = s3_error_xml("NoSuchBucket", "The specified bucket does not exist.", bucket, "req-del-b");
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        Some(b) if !b.key_index.is_empty() || b.current_objects > 0 => {
            let xml = s3_error_xml("BucketNotEmpty", "The bucket you tried to delete is not empty", bucket, "req-del-b");
            return Ok(Response::builder()
                .status(StatusCode::CONFLICT)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        Some(_) => {}
    }
    if let Err(e) = state.bucket_configs.lock().apply_bucket_delete(b_id, bucket, true) {
        return Ok(internal_error_response(
            bucket,
            &format!("Failed to persist bucket deletion: {}", e),
        ));
    }
    match engine.delete_bucket(b_id) {
        Ok(()) => {
            state.versions.write().remove_bucket(b_id);
            state.versioning.write().remove(&b_id);
            state.bucket_created_ns.write().remove(&b_id);
            if let (Some(ref pool), Some(ref dir)) = (&state.pool, &state.data_dir) {
                pool.replicate_buckets_manifest(&dir.join("buckets.manifest"));
            }
            state.emit_bucket_config_event(b_id, bucket, "", crate::events::CommitKind::BucketDelete, 0);
            Ok(Response::builder()
                .status(StatusCode::NO_CONTENT)
                .header(CONTENT_LENGTH, "0")
                .body(empty_body())
                .or_500())
        }
        Err(AWAN_ERR_BUCKET_NOT_EMPTY) => {
            let xml = s3_error_xml("BucketNotEmpty", "The bucket you tried to delete is not empty", bucket, "req-del-b");
            Ok(Response::builder()
                .status(StatusCode::CONFLICT)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
        Err(_) => {
            let xml = s3_error_xml("InternalError", "Bucket delete error", bucket, "req-del-b");
            Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn get_bucket_location(state: Arc<S3ServiceState>) -> Result<Response<ResponseBody>, hyper::Error> {
    let loc = if state.region == "us-east-1" { "" } else { state.region.as_str() };
    let xml = location_constraint_xml(loc);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500())
}

pub async fn get_bucket_versioning(
    state: Arc<S3ServiceState>,
    b_id: u32,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let status = state.versioning.read().get(&b_id).copied().unwrap_or_default();
    let inner = if status == crate::versions::Versioning::Unset {
        String::new()
    } else {
        format!("<Status>{}</Status>", status.as_str())
    };
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{}</VersioningConfiguration>",
        inner
    );
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500())
}

fn refusal_response(r: crate::fsm::Refusal, resource: &str) -> Response<ResponseBody> {
    let status = StatusCode::from_u16(r.status).unwrap_or(StatusCode::BAD_REQUEST);
    let xml = s3_error_xml(r.code, r.why, resource, "req-xml");
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500()
}

pub async fn put_bucket_versioning(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    path: &str,
    headers: &hyper::HeaderMap,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let (body_bytes, _body_guard) = match read_body_verified(&state.body_budget, &state.work, headers, body, MAX_XML_BODY, None, state.body_idle_timeout(), path).await? {
        Ok(b) => b,
        Err(resp) => return Ok(resp),
    };
    let Ok(body_str) = std::str::from_utf8(&body_bytes) else {
        return Ok(bad_request(
            "MalformedXML",
            "The XML you provided was not well-formed or did not validate against our published schema.",
            bucket,
        ));
    };
    let req = match crate::request_xml::parse_versioning(body_str) {
        Ok(r) => r,
        Err(refusal) => return Ok(refusal_response(refusal, bucket)),
    };
    match state.try_set_versioning(b_id, bucket, req.status) {
        Ok(_) => Ok(Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500()),
        Err(Ok(refusal)) => Ok(refusal_response(refusal, bucket)),
        Err(Err(e)) => Ok(internal_error_response(
            bucket,
            &format!("could not record the versioning status: {}", e),
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListObjectsQuery<'a> {
    pub prefix: &'a str,
    pub delimiter: &'a str,
    pub url_encode: bool,
    pub fetch_owner: bool,
    pub max_keys: usize,
    pub start: Vec<u8>,
}

pub fn parse_list_objects_query<'a>(
    query_map: &'a HashMap<String, String>,
    v2: bool,
) -> Result<ListObjectsQuery<'a>, (&'static str, &'static str)> {
    let q = |k: &str| query_map.get(k).map(|s| s.as_str()).unwrap_or("");
    let prefix = q("prefix");
    let delimiter = q("delimiter");
    if let Some(et) = query_map.get("encoding-type") {
        if !et.is_empty() && et != "url" {
            return Err(("InvalidArgument", "Invalid Encoding Method specified in Request"));
        }
    }
    let url_encode = q("encoding-type") == "url";
    let fetch_owner = v2 && q("fetch-owner").eq_ignore_ascii_case("true");
    let max_keys = match query_map.get("max-keys") {
        Some(s) => match s.parse::<i32>() {
            Ok(n) if n >= 0 => (n as usize).min(1000),
            _ => {
                return Err((
                    "InvalidArgument",
                    "Argument max-keys must be an integer between 0 and 2147483647",
                ));
            }
        },
        None => 1000,
    };
    let start: Vec<u8> = if v2 {
        match query_map.get("continuation-token") {
            Some(t) => match decode_hex_token(t) {
                Some(c) => c,
                None => return Err(("InvalidArgument", "The continuation token provided is incorrect")),
            },
            None => q("start-after").as_bytes().to_vec(),
        }
    } else {
        q("marker").as_bytes().to_vec()
    };
    Ok(ListObjectsQuery {
        prefix,
        delimiter,
        url_encode,
        fetch_owner,
        max_keys,
        start,
    })
}

#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
fn listing_object_owner(
    state: &S3ServiceState,
    b_id: u32,
    key: &[u8],
    target_vid: u64,
    vol_offset: u64,
    flags: u16,
    b_owner_acct: &str,
    ownership: crate::acl::BucketOwnership,
    iam: Option<&crate::iam::Iam>,
) -> Result<crate::acl::AclOwner, crate::volume::VolumeError> {
    let eff_acct = if ownership != crate::acl::BucketOwnership::BucketOwnerEnforced
        && (flags & crate::meta_index::FLAG_ATTRS != 0 || state.attr_updates.has_updates())
    {
        let key_str = String::from_utf8_lossy(key);
        state
            .object_view_for(b_id, &key_str, target_vid, vol_offset, flags)?
            .attrs
            .owner()
            .map(str::to_string)
    } else {
        None
    };
    Ok(crate::acl::owner_for_account(eff_acct.as_deref().unwrap_or(b_owner_acct), iam))
}

pub async fn list_objects(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    query_map: &HashMap<String, String>,
    v2: bool,
    iam: Option<&crate::iam::Iam>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let parsed = match parse_list_objects_query(query_map, v2) {
        Ok(p) => p,
        Err((code, msg)) => {
            let xml = s3_error_xml(code, msg, bucket, "req-list-obj");
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    };
    let (prefix, delimiter, url_encode, fetch_owner, max_keys, start) = (
        parsed.prefix,
        parsed.delimiter,
        parsed.url_encode,
        parsed.fetch_owner,
        parsed.max_keys,
        parsed.start,
    );
    let q = |k: &str| query_map.get(k).map(|s| s.as_str()).unwrap_or("");
    let page = match list_page(&state, b_id, prefix.as_bytes(), delimiter.as_bytes(), &start, max_keys) {
        Ok(p) => p,
        Err(_) => {
            return Ok(internal_error_response(
                bucket,
                "Metadata index read failed while listing objects.",
            ));
        }
    };
    let cfg = state.bucket_config_reader.load_bucket(b_id);
    let b_owner_acct = cfg.as_deref().map_or(crate::iam::ROOT_ACCOUNT, |c| c.effective_owner());
    let ownership = cfg
        .as_deref()
        .map_or(state.default_bucket_ownership, |c| c.ownership_or(state.default_bucket_ownership));
    let enc = |s: &str| if url_encode { s3_url_encode(s) } else { s.to_string() };
    let key_strings: Vec<String> = page.objects.iter().map(|(k, _)| enc(&String::from_utf8_lossy(k))).collect();
    let etag_strings: Vec<String> = page
        .objects
        .iter()
        .map(|(_, m)| {
            let is_mp = unpack_flags(m.bucket_flags) & AWAN_FLAG_MULTIPART != 0;
            format_object_etag(m.etag_hi, m.etag_lo, is_mp, unpack_part_count(m.bucket_flags))
                .trim_matches('"')
                .to_string()
        })
        .collect();
    let prefix_strings: Vec<String> = page.prefixes.iter().map(|p| enc(&String::from_utf8_lossy(p))).collect();
    let lm_strings: Vec<String> = page.objects.iter().map(|(_, m)| crate::versions::iso8601(m.created_at.saturating_mul(1_000_000))).collect();
    let mut owners: Vec<crate::acl::AclOwner> = Vec::with_capacity(page.objects.len());
    for (k, m) in &page.objects {
        let flags = crate::meta_index::unpack_flags(m.bucket_flags);
        let target_vid = {
            let key_s = String::from_utf8_lossy(k);
            state.versions.read().current(b_id, &key_s).map_or(0, |v| v.id())
        };
        let owner = match listing_object_owner(&state, b_id, k, target_vid, m.vol_offset, flags, b_owner_acct, ownership, iam) {
            Ok(o) => o,
            Err(e) => {
                return Ok(internal_error_response(
                    bucket,
                    &format!("could not read object owner attributes: {:?}", e),
                ));
            }
        };
        owners.push(owner);
    }
    let contents: Vec<S3ObjectEntry> = page
        .objects
        .iter()
        .enumerate()
        .map(|(i, (_, m))| S3ObjectEntry {
            key: &key_strings[i],
            last_modified: &lm_strings[i],
            etag: &etag_strings[i],
            size: m.size,
            owner_id: &owners[i].id,
            owner_display_name: &owners[i].display_name,
        })
        .collect();
    let cps: Vec<&str> = prefix_strings.iter().map(|s| s.as_str()).collect();
    let next = page.next.as_ref().map(|c| encode_hex_token(c));
    let xml = if v2 {
        list_objects_v2_xml_full(&ListV2 {
            bucket,
            prefix: &enc(prefix),
            delimiter: &enc(delimiter),
            start_after: &enc(q("start-after")),
            continuation_token: query_map.get("continuation-token").map(|s| s.as_str()),
            max_keys: max_keys as u32,
            truncated: page.truncated,
            next_token: next.as_deref(),
            encoding_url: url_encode,
            fetch_owner,
            contents: &contents,
            prefixes: &cps,
        })
    } else {
        let next_marker = if page.truncated {
            page.last_name.as_ref().map(|n| enc(&String::from_utf8_lossy(n)))
        } else {
            None
        };
        list_objects_v1_xml(
            bucket,
            prefix,
            &enc(delimiter),
            &enc(q("marker")),
            max_keys as u32,
            page.truncated,
            next_marker.as_deref(),
            url_encode,
            &contents,
            &cps,
        )
    };
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500())
}

pub async fn list_object_versions(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    query_map: &HashMap<String, String>,
    iam: Option<&crate::iam::Iam>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let q = |k: &str| query_map.get(k).map(|s| s.as_str()).unwrap_or("");
    let prefix = q("prefix");
    let delimiter = q("delimiter");
    let key_marker = q("key-marker");
    let version_id_marker = q("version-id-marker");

    let url = match query_map.get("encoding-type").map(|s| s.as_str()) {
        None | Some("") => false,
        Some("url") => true,
        Some(_) => {
            return Ok(bad_request(
                "InvalidArgument",
                "Invalid Encoding Method specified in Request",
                bucket,
            ));
        }
    };

    let max_keys = match query_map.get("max-keys") {
        None => 1000usize,
        Some(s) => match s.parse::<usize>() {
            Ok(n) => n.min(1000),
            Err(_) => {
                return Ok(bad_request(
                    "InvalidArgument",
                    "Argument maxKeys must be an integer between 0 and 2147483647",
                    bucket,
                ));
            }
        },
    };

    if !version_id_marker.is_empty() && key_marker.is_empty() {
        return Ok(bad_request(
            "InvalidArgument",
            "A version-id marker cannot be specified without a key marker.",
            bucket,
        ));
    }

    let enc = |s: &str| if url { s3_url_encode(s) } else { s.to_string() };

    if max_keys == 0 {
        let xml = list_versions_xml(&ListVersionsParams {
            bucket,
            prefix: &enc(prefix),
            delimiter: &enc(delimiter),
            key_marker: &enc(key_marker),
            version_id_marker,
            max_keys: 0,
            truncated: false,
            next_key_marker: None,
            next_version_id_marker: None,
            url,
            entries: &[],
            common_prefixes: &[],
        });
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }

    let mut keys: BTreeMap<String, Option<crate::meta_index::ObjectMeta>> = BTreeMap::new();
    if !version_id_marker.is_empty() {
        match state.engine.read().get_object(b_id, key_marker.as_bytes()) {
            Ok(m) => {
                if key_marker.starts_with(prefix) {
                    keys.insert(key_marker.to_string(), Some(m));
                }
            }
            Err(crate::meta_index::ERR_SPILL) => {
                return Ok(internal_error_response(
                    bucket,
                    "Metadata index read failed while listing object versions.",
                ));
            }
            Err(_) => {}
        }
    }
    let mut cursor = key_marker.as_bytes().to_vec();
    loop {
        let batch = match state.engine.read().try_list_keys(b_id, prefix.as_bytes(), &cursor, 1000) {
            Ok(b) => b,
            Err(_) => {
                return Ok(internal_error_response(
                    bucket,
                    "Metadata index read failed while listing object versions.",
                ));
            }
        };
        if batch.is_empty() {
            break;
        }
        for (k, m) in batch {
            cursor = k.clone();
            keys.insert(String::from_utf8_lossy(&k).into_owned(), Some(m));
        }
    }

    let histories: HashMap<String, Vec<crate::versions::Version>> = {
        let vs = state.versions.read();
        vs.keys_of(b_id, prefix)
            .into_iter()
            .filter(|k| {
                if version_id_marker.is_empty() {
                    k.as_str() > key_marker
                } else {
                    k.as_str() >= key_marker
                }
            })
            .map(|k| {
                let list = vs.versions(b_id, &k).map(|l| l.to_vec()).unwrap_or_default();
                (k, list)
            })
            .collect()
    };
    for k in histories.keys() {
        keys.entry(k.clone()).or_insert(None);
    }

    let mut entries: Vec<VersionListing> = Vec::new();
    let mut common_prefixes: Vec<String> = Vec::new();
    let mut last_cp_raw: Option<String> = None;
    let mut last_key_raw: Option<String> = None;
    let mut last_vid: Option<String> = None;
    let mut truncated = false;

    'outer: for (k, row) in keys {
        if !delimiter.is_empty() {
            if let Some(pos) = k[prefix.len()..].find(delimiter) {
                let cp = &k[..prefix.len() + pos + delimiter.len()];
                if !key_marker.is_empty() && cp <= key_marker {
                    continue;
                }
                if last_cp_raw.as_deref() == Some(cp) {
                    continue;
                }
                if entries.len() + common_prefixes.len() >= max_keys {
                    truncated = true;
                    break 'outer;
                }
                last_cp_raw = Some(cp.to_string());
                last_key_raw = Some(cp.to_string());
                last_vid = None;
                common_prefixes.push(enc(cp));
                continue;
            }
        }

        let versions: Vec<crate::versions::Version> = match histories.get(&k) {
            Some(h) => h.clone(),
            None => row.iter().map(null_version_of).collect(),
        };

        let start_idx = if k == key_marker && !version_id_marker.is_empty() {
            if let Some(pos) = versions.iter().position(|v| v.id_string() == version_id_marker) {
                pos + 1
            } else if let Some(target_id) = crate::versions::parse_id(version_id_marker) {
                if target_id == 0 {
                    versions.len()
                } else {
                    versions
                        .iter()
                        .position(|v| !v.null && v.ts < target_id || v.null)
                        .unwrap_or(versions.len())
                }
            } else {
                0
            }
        } else {
            0
        };

        let cfg = state.bucket_config_reader.load_bucket(b_id);
        let b_owner_acct = cfg.as_deref().map_or(crate::iam::ROOT_ACCOUNT, |c| c.effective_owner());
        let ownership = cfg
            .as_deref()
            .map_or(state.default_bucket_ownership, |c| c.ownership_or(state.default_bucket_ownership));

        for (orig_idx, v) in versions.iter().enumerate().skip(start_idx) {
            if entries.len() + common_prefixes.len() >= max_keys {
                truncated = true;
                break 'outer;
            }
            let vid = v.id_string();
            let v_owner = match listing_object_owner(
                &state,
                b_id,
                k.as_bytes(),
                v.id(),
                v.vol_offset,
                v.flags,
                b_owner_acct,
                ownership,
                iam,
            ) {
                Ok(o) => o,
                Err(e) => {
                    return Ok(internal_error_response(
                        bucket,
                        &format!("could not read version owner attributes: {:?}", e),
                    ));
                }
            };
            entries.push(VersionListing {
                key: enc(&k),
                version_id: vid.clone(),
                latest: orig_idx == 0,
                marker: v.marker,
                last_modified: crate::versions::iso8601(v.modified),
                etag: version_etag(v).trim_matches('"').to_string(),
                size: v.size,
                owner_id: v_owner.id,
                owner_display_name: v_owner.display_name,
            });
            last_key_raw = Some(k.clone());
            last_vid = Some(vid);
        }
    }

    let next_key_marker = if truncated { last_key_raw.as_deref().map(&enc) } else { None };
    let next_version_id_marker = if truncated { last_vid.as_deref() } else { None };
    let cp_refs: Vec<&str> = common_prefixes.iter().map(|s| s.as_str()).collect();
    let xml = list_versions_xml(&ListVersionsParams {
        bucket,
        prefix: &enc(prefix),
        delimiter: &enc(delimiter),
        key_marker: &enc(key_marker),
        version_id_marker,
        max_keys: max_keys as u32,
        truncated,
        next_key_marker: next_key_marker.as_deref(),
        next_version_id_marker,
        url,
        entries: &entries,
        common_prefixes: &cp_refs,
    });
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500())
}

struct DeletedOutcome<'a> {
    key: &'a str,
    version_id: Option<&'a str>,
    delete_marker: bool,
    delete_marker_version_id: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub async fn delete_objects(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    path: &str,
    headers: &hyper::HeaderMap,
    may_delete: impl Fn(&str, Option<&str>) -> bool,
    may_bypass: impl Fn(&str, Option<&str>) -> bool,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let (body_bytes, _body_guard) = match read_body_verified(&state.body_budget, &state.work, headers, body, MAX_XML_BODY, None, state.body_idle_timeout(), path).await? {
        Ok(b) => b,
        Err(resp) => return Ok(resp),
    };
    let Ok(body_str) = std::str::from_utf8(&body_bytes) else {
        return Ok(bad_request(
            "MalformedXML",
            "The XML you provided was not well-formed or did not validate against our published schema.",
            bucket,
        ));
    };
    let req = match crate::request_xml::parse_delete_objects(body_str) {
        Ok(r) => r,
        Err(refusal) => return Ok(refusal_response(refusal, bucket)),
    };

    let mut ok_keys: Vec<DeletedOutcome<'_>> = Vec::new();
    let mut failed: Vec<(String, Option<String>, &'static str, String)> = Vec::new();
    for obj in &req.objects {
        let k = &obj.key;
        let vid = obj.version_id.as_deref();
        if let Err(code) = crate::s3_api::validate_s3_key(k) {
            failed.push((
                k.clone(),
                vid.map(str::to_string),
                code.as_str(),
                "The specified key is not valid.".to_string(),
            ));
            continue;
        }
        if !may_delete(k, vid) {
            if state.has_security_audit() {
                let ev = crate::security_audit::SecurityAuditEvent::new(
                    crate::security_audit::SecurityAuditCategory::AuthDenial,
                    "authz_denied",
                    crate::security_audit::SecurityAuditSeverity::Warning,
                    crate::security_audit::SecurityAuditOutcome::Denied,
                )
                .with_operation("DeleteObjects")
                .with_method("POST")
                .with_bucket(Some(bucket))
                .with_key(Some(k))
                .with_version_id(vid)
                .with_http_status(403)
                .with_error_code("AccessDenied");
                state.emit_security_audit(ev, &[]);
            }
            failed.push((k.clone(), vid.map(str::to_string), "AccessDenied", "Access Denied".to_string()));
            continue;
        }
        let conds = crate::precondition::DeleteConditions {
            if_match: obj.etag.clone(),
            if_none_match: None,
            if_match_last_modified_secs: obj.last_modified_secs,
            if_match_size: obj.size,
        };
        match vid {
            Some(v) => match crate::versions::parse_id(v) {
                Some(id) => match state.delete_version_conditional(b_id, k, id, &conds, may_bypass(k, vid)).await {
                    Ok(removed) => {
                        let is_dm = removed.is_some_and(|ver| ver.marker);
                        ok_keys.push(DeletedOutcome {
                            key: k.as_str(),
                            version_id: Some(v),
                            delete_marker: is_dm,
                            delete_marker_version_id: if is_dm { Some(v.to_string()) } else { None },
                        });
                    }
                    Err(crate::s3_api::DeleteError::PreconditionFailed(_)) => failed.push((
                        k.clone(),
                        Some(v.to_string()),
                        "PreconditionFailed",
                        "At least one of the pre-conditions you specified did not hold.".to_string(),
                    )),
                    Err(crate::s3_api::DeleteError::AccessDenied) => failed.push((
                        k.clone(),
                        Some(v.to_string()),
                        "AccessDenied",
                        "Access Denied".to_string(),
                    )),
                    Err(crate::s3_api::DeleteError::Internal(e)) => failed.push((k.clone(), Some(v.to_string()), "InternalError", e)),
                },
                None => failed.push((
                    k.clone(),
                    Some(v.to_string()),
                    "NoSuchVersion",
                    "The specified version does not exist.".to_string(),
                )),
            },
            None => match state.delete_key_conditional(b_id, k, &conds).await {
                Ok(dm_vid) => {
                    let is_dm = dm_vid.is_some();
                    ok_keys.push(DeletedOutcome {
                        key: k.as_str(),
                        version_id: None,
                        delete_marker: is_dm,
                        delete_marker_version_id: dm_vid,
                    });
                }
                Err(crate::s3_api::DeleteError::PreconditionFailed(_)) => failed.push((
                    k.clone(),
                    None,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold.".to_string(),
                )),
                Err(crate::s3_api::DeleteError::AccessDenied) => {
                    if state.has_security_audit() {
                        let ev = crate::security_audit::SecurityAuditEvent::new(
                            crate::security_audit::SecurityAuditCategory::ObjectLock,
                            "compliance_delete_refused",
                            crate::security_audit::SecurityAuditSeverity::Warning,
                            crate::security_audit::SecurityAuditOutcome::Denied,
                        )
                        .with_operation("DeleteObjects")
                        .with_bucket(Some(bucket))
                        .with_key(Some(k))
                        .with_http_status(403)
                        .with_error_code("AccessDenied");
                        state.emit_security_audit(ev, &[]);
                    }
                    failed.push((
                        k.clone(),
                        None,
                        "AccessDenied",
                        "Access Denied".to_string(),
                    ));
                }
                Err(crate::s3_api::DeleteError::Internal(e)) => failed.push((k.clone(), None, "InternalError", e)),
            },
        }
    }
    let deleted: Vec<DeleteItemResult> = if req.quiet {
        Vec::new()
    } else {
        ok_keys
            .iter()
            .map(|o| DeleteItemResult {
                key: o.key,
                version_id: o.version_id,
                delete_marker: o.delete_marker,
                delete_marker_version_id: o.delete_marker_version_id.as_deref(),
            })
            .collect()
    };
    let errors: Vec<DeleteErrorItem> = failed
        .iter()
        .map(|(k, v, c, e)| DeleteErrorItem {
            key: k,
            version_id: v.as_deref(),
            code: c,
            message: e,
        })
        .collect();
    let xml = delete_objects_result_xml(&deleted, &errors);
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_tokens_are_hex_digits_only() {
        assert_eq!(decode_hex_token(&encode_hex_token(b"bkt-a")), Some(b"bkt-a".to_vec()));
        assert_eq!(decode_hex_token("2B61"), Some(b"+a".to_vec()), "either case");
        for bad in ["+a", "+6", "-1", " 1", "0x", "zz", "abc"] {
            assert_eq!(decode_hex_token(bad), None, "{:?}", bad);
        }
    }
}
