use super::OrInternalError;
use bytes::Bytes;
use hyper::header::{CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG};
use hyper::{HeaderMap, Response, StatusCode};
use md5::{Digest, Md5};
use std::collections::HashMap;
use std::sync::Arc;

use crate::meta_index::{AWAN_FLAG_ACTIVE, AWAN_FLAG_MULTIPART};
use crate::meta_index::{unpack_flags, unpack_part_count};
use crate::multipart::{
    complete_multipart_upload_result_xml_with_checksum, copy_part_result_xml, encode_extents_manifest,
    initiate_multipart_upload_result_xml, list_multipart_uploads_result_xml, list_parts_result_xml,
    ListPartsPage, ListUploadsPage,
};
use crate::precondition::{
    precondition, ObjectFacts,
    PreconditionOutcome,
};
use crate::s3_api::{
    bad_request, compute_md5, drain_body, empty_body, engine_error_response, full_body,
    internal_error_response, percent_decode_path, read_body_admitted, read_body_verified,
    request_timeout_response,
    s3_url_encode, ResponseBody, S3ServiceState, CHUNK_FRAMING_SLACK, MAX_OBJECT_BODY,
    MAX_XML_BODY, STREAM_PUT_MIN,
};
use crate::xml::s3_error_xml;

use super::object::{
    find_version, finish_version_put, format_object_etag, last_modified_secs_from_ms, last_modified_secs_from_ns, no_such_version,
    precondition_failure_response, sse_error_response, version_etag, with_sse_header_pairs, with_sse_headers,
};

fn upload_sse_refusal(r: crate::fsm::Refusal, key: &str, req_id: &str) -> Response<ResponseBody> {
    let status = StatusCode::from_u16(r.status).unwrap_or(StatusCode::BAD_REQUEST);
    let xml = s3_error_xml(r.code, r.why, key, req_id);
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500()
}

async fn check_upload_sse_async(
    state: &S3ServiceState,
    upload_id: &str,
    op: crate::multipart::UploadSseOp,
    req_sse: &crate::sse::WriteSseRequest,
    key: &str,
    req_id: &str,
) -> Result<Option<(crate::sse::SseAttr, crate::sse::SseDek)>, Box<Response<ResponseBody>>> {
    match state.multipart.check_upload_sse_fsm(
        upload_id,
        op,
        req_sse,
        state.sse_master_key.as_deref(),
    ) {
        Ok(crate::multipart::UploadSseCheck::Ready(pair)) => Ok(pair),
        Ok(crate::multipart::UploadSseCheck::NeedsKmsUnwrap {
            bucket_id,
            key: upload_key,
            attr,
        }) => {
            let init_ctx = crate::sse::SseObjectContext::new(bucket_id, &upload_key, 0);
            let kms_provider = state.kms_provider();
            match crate::kms::authorize_read_sse_async(
                Some(&attr),
                None,
                state.sse_master_key.as_deref(),
                kms_provider.as_ref(),
                &state.kms_metrics,
                &init_ctx,
                false,
            )
            .await
            {
                Ok(Some(dek)) => Ok(Some((attr, dek))),
                Ok(None) => Err(Box::new(internal_error_response(
                    key,
                    "SSE-KMS upload DEK missing after authorization",
                ))),
                Err(e) => Err(Box::new(sse_error_response(e, key, false))),
            }
        }
        Err(r) => Err(Box::new(upload_sse_refusal(r, key, req_id))),
    }
}

pub async fn list_multipart_uploads(
    state: Arc<S3ServiceState>,
    bucket: &str,
    query_map: &HashMap<String, String>,
    iam: Option<&crate::iam::Iam>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let q = |k: &str| query_map.get(k).map(|s| s.as_str()).unwrap_or("");
    if let Some(et) = query_map.get("encoding-type") {
        if !et.is_empty() && et != "url" {
            return Ok(bad_request(
                "InvalidArgument",
                "Invalid Encoding Method specified in Request",
                bucket,
            ));
        }
    }
    let url_encode = q("encoding-type") == "url";
    let max_uploads = match query_map.get("max-uploads") {
        Some(s) => match s.parse::<i32>() {
            Ok(n) if n >= 0 => (n as usize).min(1000),
            _ => {
                return Ok(bad_request(
                    "InvalidArgument",
                    "Argument max-uploads must be an integer between 0 and 2147483647",
                    bucket,
                ));
            }
        },
        None => 1000,
    };

    let prefix = q("prefix");
    let delimiter = q("delimiter");
    let key_marker = q("key-marker");
    let upload_id_marker = q("upload-id-marker");

    let mut active: Vec<_> = {
        let uploads_guard = state.multipart.uploads.read();
        uploads_guard
            .values()
            .filter(|u| u.bucket == bucket && u.key.starts_with(prefix))
            .cloned()
            .collect()
    };
    active.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.upload_id.cmp(&b.upload_id)));

    enum Item<'a> {
        Upload(&'a crate::multipart::MultipartUpload),
        Prefix(String),
    }

    let mut items: Vec<Item<'_>> = Vec::new();
    let mut last_cp: Option<String> = None;
    for u in &active {
        if !delimiter.is_empty() {
            if let Some(pos) = u.key[prefix.len()..].find(delimiter) {
                let cp = u.key[..prefix.len() + pos + delimiter.len()].to_string();
                if !key_marker.is_empty() && cp.as_str() <= key_marker {
                    continue;
                }
                if last_cp.as_deref() == Some(cp.as_str()) {
                    continue;
                }
                last_cp = Some(cp.clone());
                items.push(Item::Prefix(cp));
                continue;
            }
        }
        if !key_marker.is_empty() {
            let cmp = if upload_id_marker.is_empty() {
                u.key.as_str() > key_marker
            } else {
                (u.key.as_str(), u.upload_id.as_str()) > (key_marker, upload_id_marker)
            };
            if !cmp {
                continue;
            }
        }
        items.push(Item::Upload(u));
    }

    let is_truncated = max_uploads > 0 && items.len() > max_uploads;
    let take_n = items.len().min(max_uploads);
    let mut page_uploads: Vec<(String, String, u64, String, String, String, String)> = Vec::new();
    let mut page_prefixes: Vec<String> = Vec::new();
    let mut next_key_marker = String::new();
    let mut next_upload_id_marker = String::new();

    let enc = |v: &str| if url_encode { s3_url_encode(v) } else { v.to_string() };

    for item in items.into_iter().take(take_n) {
        match item {
            Item::Upload(u) => {
                if is_truncated {
                    next_key_marker = u.key.clone();
                    next_upload_id_marker = u.upload_id.clone();
                }
                let init = crate::acl::owner_for_account(&u.initiator_account, iam);
                let own = crate::acl::owner_for_account(&u.owner_account, iam);
                page_uploads.push((enc(&u.key), u.upload_id.clone(), u.initiated_at, init.id, init.display_name, own.id, own.display_name));
            }
            Item::Prefix(cp) => {
                if is_truncated {
                    next_key_marker = cp.clone();
                    next_upload_id_marker.clear();
                }
                page_prefixes.push(enc(&cp));
            }
        }
    }

    let xml = list_multipart_uploads_result_xml(&ListUploadsPage {
        bucket,
        prefix: &enc(prefix),
        delimiter: &enc(delimiter),
        key_marker: &enc(key_marker),
        upload_id_marker,
        next_key_marker: &enc(&next_key_marker),
        next_upload_id_marker: &next_upload_id_marker,
        max_uploads,
        is_truncated,
        encoding_url: url_encode,
        uploads: &page_uploads,
        common_prefixes: &page_prefixes,
    });
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500())
}

#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
pub async fn create_multipart_upload(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    writer_account: &str,
    bucket_owner: &str,
    iam: Option<&crate::iam::Iam>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let req_cksum = match crate::checksum::requested_checksum(headers) {
        Ok(Some(c)) => Some(c),
        Ok(None) => match headers.get("x-amz-checksum-algorithm").and_then(|v| v.to_str().ok()) {
            Some(name) => match crate::checksum::ChecksumAlgorithm::from_header_name(name) {
                Some(alg) => Some((alg, None)),
                None => return Ok(bad_request("InvalidRequest", "unsupported checksum algorithm", key)),
            },
            None => None,
        },
        Err(r) => return Ok(bad_request(r.code, r.why, key)),
    };
    let cksum_type = if let Some((alg, _)) = req_cksum {
        let explicit = headers.get("x-amz-checksum-type").and_then(|v| v.to_str().ok()).map(|s| s.trim());
        match explicit {
            Some(t) if t.eq_ignore_ascii_case("FULL_OBJECT") => Some("FULL_OBJECT".to_string()),
            Some(t) if t.eq_ignore_ascii_case("COMPOSITE") => Some("COMPOSITE".to_string()),
            Some(_) => return Ok(bad_request("InvalidRequest", "unsupported checksum type", key)),
            None => Some(if alg == crate::checksum::ChecksumAlgorithm::Crc64Nvme { "FULL_OBJECT" } else { "COMPOSITE" }.to_string()),
        }
    } else {
        None
    };
    let write_sse_req = match crate::sse::parse_write_sse_request(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let bkt_cfg = state.bucket_config_reader.load_bucket(b_id);
    let init_ctx = crate::sse::SseObjectContext::new(b_id, key, 0);
    let kms_provider = state.kms_provider();
    let sse_attr = match crate::kms::resolve_write_sse_v3_async(
        &write_sse_req,
        bkt_cfg.as_deref().and_then(|c| c.encryption()),
        state.sse_master_key.as_deref(),
        kms_provider.as_ref(),
        &state.kms_metrics,
        &init_ctx,
        true,
        true,
        0,
    )
    .await
    {
        Ok(p) => p.map(|(a, _)| a),
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let mut attrs = match super::object::request_attrs_map(headers, key, None) {
        Ok(a) => a,
        Err(resp) => return Ok(resp),
    };
    if let Err(resp) = super::object::apply_lock_headers_and_default(&state, b_id, key, headers, &mut attrs, false, false) {
        return Ok(resp);
    }
    let eff_owner = match super::object::apply_object_ownership_and_acl(&state, b_id, key, headers, writer_account, bucket_owner, iam, &mut attrs) {
        Ok(o) => o,
        Err(resp) => return Ok(resp),
    };
    let tag_set = match crate::ops::tagging::parse_tagging_header_from(headers, key) {
        Ok(t) => t,
        Err(resp) => return Ok(resp),
    };
    let upload_id = match state.multipart.create_upload_with_sse(bucket, b_id, key, sse_attr.clone()) {
        Ok(id) => id,
        Err(e) => return Ok(internal_error_response(key, &format!("could not start the upload: {}", e))),
    };
    let eff_init = if writer_account.is_empty() { crate::iam::ROOT_ACCOUNT } else { writer_account };
    state.multipart.set_upload_owners(&upload_id, eff_init, &eff_owner);
    if !attrs.is_empty() {
        state.multipart.set_upload_attrs(&upload_id, attrs);
    }
    if let (Some((alg, _)), Some(ref ct)) = (&req_cksum, &cksum_type) {
        state.multipart.set_upload_checksum(&upload_id, *alg, ct.clone());
    }
    if let Some(tags) = tag_set {
        state.multipart.set_upload_tags(&upload_id, tags);
    }
    let xml = initiate_multipart_upload_result_xml(bucket, key, &upload_id);
    let mut resp = with_sse_headers(
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml"),
        sse_attr.as_ref(),
    );
    if let (Some((alg, _)), Some(ref ct)) = (&req_cksum, &cksum_type) {
        resp = resp
            .header("x-amz-checksum-algorithm", alg.name())
            .header("x-amz-checksum-type", ct.as_str());
    }
    Ok(resp.body(full_body(Bytes::from(xml))).or_500())
}

#[allow(clippy::too_many_arguments)]
pub async fn upload_part(
    state: Arc<S3ServiceState>,
    bucket: &str,
    key: &str,
    path: &str,
    query_map: &HashMap<String, String>,
    headers: &HeaderMap,
    mut chunk_verifier: Option<crate::auth::ChunkVerifier>,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let upload_id = &query_map["uploadId"];
    if state.multipart.validate_upload_target(upload_id, bucket, key).is_err() {
        let xml = s3_error_xml("NoSuchUpload", "The specified upload does not exist.", key, "req-up-part");
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    let part_num: u32 = match query_map["partNumber"].parse::<u32>() {
        Ok(n) if (1..=10_000).contains(&n) => n,
        _ => {
            let xml = s3_error_xml("InvalidArgument", "Part number must be an integer between 1 and 10000, inclusive", key, "req-up-part");
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    };
    let content_md5_hdr = match headers.get("content-md5") {
        Some(v) => {
            let s = v.to_str().unwrap_or("");
            if crate::checksum::base64_decode(s).is_none_or(|b| b.len() != 16) {
                let xml = s3_error_xml("InvalidDigest", "The Content-MD5 you specified was invalid.", key, "req-up-part");
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
            Some(s.to_string())
        }
        None => None,
    };

    let is_chunked = crate::auth::is_aws_chunked(headers);
    let signed_headers = headers.clone();
    let req_sse = match crate::sse::parse_write_sse_request(&signed_headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let upload_sse = match check_upload_sse_async(
        &state,
        upload_id,
        crate::multipart::UploadSseOp::UploadPart,
        &req_sse,
        key,
        "req-up-part",
    )
    .await
    {
        Ok(s) => s,
        Err(resp) => return Ok(*resp),
    };
    let upload_info = state.multipart.upload_checksum_info(upload_id);
    let req_checksum = match crate::checksum::requested_checksum(&signed_headers) {
        Ok(Some(c)) => Some(c),
        Ok(None) => upload_info.as_ref().and_then(|(alg, _)| alg.map(|a| (a, None))),
        Err(r) => return Ok(bad_request(r.code, r.why, key)),
    };
    let declared_len = signed_headers
        .get(if is_chunked { "x-amz-decoded-content-length" } else { "content-length" })
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    let has_te_chunked = signed_headers
        .get_all(hyper::header::TRANSFER_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("chunked")));
    if declared_len.is_none() && !is_chunked && !has_te_chunked {
        let xml = s3_error_xml(
            "MissingContentLength",
            "You must provide the Content-Length HTTP header.",
            key,
            "req-up-part-len",
        );
        return Ok(Response::builder()
            .status(StatusCode::LENGTH_REQUIRED)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    if let Some(len) = declared_len.filter(|&n| n > STREAM_PUT_MIN) {
        if upload_info.is_none() {
            let xml = s3_error_xml("NoSuchUpload", "The specified upload does not exist.", key, "req-up-part");
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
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
                    return Ok(bad_request(
                        "XAmzContentSHA256Mismatch",
                        "The provided 'x-amz-content-sha256' header is invalid.",
                        key,
                    ));
                }
            },
            None if signed_headers.contains_key("authorization") => {
                return Ok(bad_request(
                    "XAmzContentSHA256Mismatch",
                    "Missing x-amz-content-sha256 header on signed streaming upload.",
                    key,
                ));
            }
            None => None,
        };
        enum PartMsg {
            Data(crate::work::InflightBuf),
            Finish,
        }
        enum PipelineFailure {
            Timeout,
            Hyper(hyper::Error),
            ChunkDecode(&'static str),
            BadRequest(&'static str, String),
            Internal(String),
        }
        const PART_COALESCE: usize = crate::multipart::PART_CHUNK;
        let (tx, mut rx) = tokio::sync::mpsc::channel::<PartMsg>(2);
        let mut tx = Some(tx);
        let (recycle_tx, recycle_rx) = tokio::sync::mpsc::channel::<crate::work::InflightBuf>(2);
        let mut recycle_rx = Some(recycle_rx);
        let _ = recycle_tx.try_send(crate::work::InflightBuf::with_capacity(&state.work, PART_COALESCE));
        let mp_for_task = Arc::clone(&state.multipart);
        let uid_for_task = upload_id.to_string();
        let upload_b_id = state.multipart.upload_bucket_id(upload_id).unwrap_or(0);
        let key_for_task = key.to_string();
        let sse_for_task = upload_sse.as_ref().map(|(a, d)| (a.clone(), d.clone()));
        let mut writer_task = Some(tokio::task::spawn_blocking(
            move || -> Result<Option<std::path::PathBuf>, (&'static str, String)> {
                let mut enc_writer = match sse_for_task {
                    Some((ref attr, ref dek)) => {
                        let part_prefix = crate::sse::random_bytes::<8>()
                            .map_err(|e| ("InternalError", format!("SSE init failed: {}", e)))?;
                        let chunk_ctx = crate::sse::SseObjectContextOwned {
                            bucket_id: upload_b_id,
                            key: key_for_task,
                            version_id: attr.chunk_aad_version_id(0),
                        };
                        Some(
                            crate::sse::Awe2EncryptWriter::new(dek, chunk_ctx, part_prefix, part_num, len)
                                .map_err(|e| ("InternalError", format!("SSE init failed: {}", e)))?,
                        )
                    }
                    None => None,
                };
                let mut writer = mp_for_task
                    .begin_part(&uid_for_task, part_num)
                    .map_err(|e| ("InternalError", format!("could not store the part: {}", e)))?;
                let mut plain_fed = 0u64;
                while let Some(msg) = rx.blocking_recv() {
                    match msg {
                        PartMsg::Data(mut buf) => {
                            if plain_fed + buf.len() as u64 > len {
                                return Err(("IncompleteBody", "more bytes than the declared length".to_string()));
                            }
                            plain_fed += buf.len() as u64;
                            if let Some(ew) = enc_writer.as_mut() {
                                match ew.write(&buf, &mut |ct| writer.write_coalesced(ct)) {
                                    Ok(()) => {}
                                    Err(Ok(e)) => return Err(("InternalError", format!("SSE-C encrypt failed: {}", e))),
                                    Err(Err(e)) => return Err(("InternalError", format!("could not store the part: {}", e))),
                                }
                            } else if let Err(e) = writer.write_coalesced(&buf) {
                                return Err(("InternalError", format!("could not store the part: {}", e)));
                            }
                            buf.clear();
                            let _ = recycle_tx.try_send(buf);
                        }
                        PartMsg::Finish => {
                            if let Some(ew) = enc_writer.take() {
                                match ew.finish(|ct| writer.write_coalesced(ct)) {
                                    Ok(_) => {}
                                    Err(Ok(e)) => return Err(("InternalError", format!("SSE-C finish failed: {}", e))),
                                    Err(Err(e)) => return Err(("InternalError", format!("could not store the part: {}", e))),
                                }
                            }
                            let p = writer
                                .finish()
                                .map_err(|e| ("InternalError", format!("could not store the part: {}", e)))?;
                            return Ok(Some(p));
                        }
                    }
                }
                Ok(None)
            },
        ));
        let mut sha = declared_sha.as_ref().map(|_| sha2::Sha256::new());
        let mut md5 = Some(Md5::new());
        let mut sse_etag = upload_sse
            .as_ref()
            .filter(|(a, _)| a.uses_opaque_etag())
            .map(|(_, d)| crate::sse::SsecPartEtag::new(d, part_num));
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
        let mut cur_buf = crate::work::InflightBuf::with_capacity(&state.work, PART_COALESCE);
        let mut total_fed: u64 = 0;
        let mut pipe_state = crate::fsm::PartPipelineState::Filling;
        let mut failure: Option<PipelineFailure> = None;
        let mut staged_path: Option<std::path::PathBuf> = None;
        let mut stream_cksum_out: Option<(crate::checksum::ChecksumAlgorithm, String)> = None;
        loop {
            match pipe_state {
                crate::fsm::PartPipelineState::Filling => {
                    let ev = match crate::body_timeout::next_frame_with_idle(&mut body, idle_timeout).await {
                        Ok(Some(Ok(frame))) => {
                            if let Ok(data) = frame.into_data() {
                                if let Some(h) = sha.as_mut() {
                                    h.update(&data);
                                }
                                let mut ready: Vec<crate::work::InflightBuf> = Vec::new();
                                let fed = {
                                    let mut sink = |d: &[u8]| -> Result<(), String> {
                                        if total_fed + d.len() as u64 > len {
                                            return Err("more bytes than the declared length".to_string());
                                        }
                                        total_fed += d.len() as u64;
                                        if let Some(m) = md5.as_mut() {
                                            m.update(d);
                                        }
                                        if let Some(e) = sse_etag.as_mut() {
                                            e.update(d);
                                        }
                                        if let Some(h) = cksum_hasher.as_mut() {
                                            h.update(d);
                                        }
                                        let mut rem = d;
                                        while !rem.is_empty() {
                                            let take = (PART_COALESCE - cur_buf.len()).min(rem.len());
                                            cur_buf.extend_from_slice(&rem[..take]);
                                            rem = &rem[take..];
                                            if cur_buf.len() == PART_COALESCE {
                                                let next_buf = recycle_rx
                                                    .as_mut()
                                                    .and_then(|rx| rx.try_recv().ok())
                                                    .unwrap_or_else(|| {
                                                        crate::work::InflightBuf::with_capacity(&state.work, PART_COALESCE)
                                                    });
                                                ready.push(std::mem::replace(&mut cur_buf, next_buf));
                                            }
                                        }
                                        Ok(())
                                    };
                                    match decoder.as_mut() {
                                        Some(dec) => dec.push(&data, &mut sink),
                                        None => sink(&data).map_err(crate::aws_chunked::PushError::Sink),
                                    }
                                };
                                match fed {
                                    Ok(()) => {
                                        let mut send_err_ev = None;
                                        let Some(sender) = tx.as_ref() else {
                                            return Ok(internal_error_response(key, "the part pipeline lost its sender while filling"));
                                        };
                                        for full_buf in ready {
                                            if sender.send(PartMsg::Data(full_buf)).await.is_err() {
                                                let (ev, fail) = match writer_task.take() {
                                                    Some(t) => match t.await {
                                                        Ok(Err(("IncompleteBody", msg))) => (
                                                            crate::fsm::PartPipelineEvent::LengthMismatch,
                                                            PipelineFailure::BadRequest("IncompleteBody", msg),
                                                        ),
                                                        Ok(Err((_, msg))) => (
                                                            crate::fsm::PartPipelineEvent::WriteError,
                                                            PipelineFailure::Internal(msg),
                                                        ),
                                                        Ok(Ok(_)) => (
                                                            crate::fsm::PartPipelineEvent::WriteError,
                                                            PipelineFailure::Internal("could not store the part: writer closed early".to_string()),
                                                        ),
                                                        Err(e) => (
                                                            crate::fsm::PartPipelineEvent::WriteError,
                                                            PipelineFailure::Internal(format!("part writer panicked: {:?}", e)),
                                                        ),
                                                    },
                                                    None => (
                                                        crate::fsm::PartPipelineEvent::WriteError,
                                                        PipelineFailure::Internal("could not store the part: writer missing".to_string()),
                                                    ),
                                                };
                                                failure = Some(fail);
                                                send_err_ev = Some(ev);
                                                break;
                                            }
                                        }
                                        send_err_ev.unwrap_or(crate::fsm::PartPipelineEvent::Frame)
                                    }
                                    Err(crate::aws_chunked::PushError::Decode(e)) => {
                                        failure = Some(PipelineFailure::ChunkDecode(e));
                                        crate::fsm::PartPipelineEvent::Disconnect
                                    }
                                    Err(crate::aws_chunked::PushError::Sink(e)) if e.starts_with("more bytes") => {
                                        failure = Some(PipelineFailure::BadRequest(
                                            "IncompleteBody",
                                            "The body is longer than its declared length.".to_string(),
                                        ));
                                        crate::fsm::PartPipelineEvent::LengthMismatch
                                    }
                                    Err(crate::aws_chunked::PushError::Sink(e)) => {
                                        failure = Some(PipelineFailure::Internal(format!("could not store the part: {}", e)));
                                        crate::fsm::PartPipelineEvent::WriteError
                                    }
                                }
                            } else {
                                crate::fsm::PartPipelineEvent::Frame
                            }
                        }
                        Ok(Some(Err(e))) => {
                            failure = Some(PipelineFailure::Hyper(e));
                            crate::fsm::PartPipelineEvent::Disconnect
                        }
                        Err(crate::body_timeout::BodyIdleTimeout) => {
                            failure = Some(PipelineFailure::Timeout);
                            crate::fsm::PartPipelineEvent::Disconnect
                        }
                        Ok(None) => crate::fsm::PartPipelineEvent::EndOfBody,
                    };
                    pipe_state = match crate::fsm::part_pipeline_step(pipe_state, ev) {
                        Ok(next) => next,
                        Err(r) => {
                            failure.get_or_insert_with(|| PipelineFailure::Internal(r.why.to_string()));
                            crate::fsm::PartPipelineState::Failed
                        }
                    };
                }
                crate::fsm::PartPipelineState::Draining => {
                    let ev = 'drain: {
                        if decoder.as_ref().is_some_and(|d| d.finish().is_err()) || total_fed != len {
                            failure = Some(PipelineFailure::BadRequest(
                                "IncompleteBody",
                                "You did not provide the number of bytes specified by the Content-Length HTTP header.".to_string(),
                            ));
                            break 'drain crate::fsm::PartPipelineEvent::LengthMismatch;
                        }
                        if let (Some(h), Some(want)) = (sha.take(), declared_sha.as_ref()) {
                            let got: String = h.finalize().iter().map(|b| format!("{:02x}", b)).collect();
                            if &got != want {
                                failure = Some(PipelineFailure::BadRequest(
                                    "XAmzContentSHA256Mismatch",
                                    "The provided 'x-amz-content-sha256' header does not match what was computed.".to_string(),
                                ));
                                break 'drain crate::fsm::PartPipelineEvent::HashError;
                            }
                        }
                        let trailer_cksum = trailer_cksum_slot.lock().take();
                        let trailer_promised = signed_headers.contains_key("x-amz-trailer");
                        if trailer_promised && trailer_cksum.is_none() {
                            failure = Some(PipelineFailure::BadRequest(
                                "BadDigest",
                                "The declared x-amz-trailer checksum was not provided in the chunked body.".to_string(),
                            ));
                            break 'drain crate::fsm::PartPipelineEvent::HashError;
                        }
                        if let (Some((alg, expected_opt)), Some(h)) = (req_checksum.as_ref(), cksum_hasher.take()) {
                            let got = h.finish_base64();
                            if let Some(expected) = expected_opt {
                                if &got != expected {
                                    failure = Some(PipelineFailure::BadRequest(
                                        "BadDigest",
                                        "The checksum you specified did not match what we received.".to_string(),
                                    ));
                                    break 'drain crate::fsm::PartPipelineEvent::HashError;
                                }
                            }
                            if let Some((t_alg, ref t_val)) = trailer_cksum {
                                if t_alg != *alg || &got != t_val {
                                    failure = Some(PipelineFailure::BadRequest(
                                        "BadDigest",
                                        "The checksum you specified did not match what we received.".to_string(),
                                    ));
                                    break 'drain crate::fsm::PartPipelineEvent::HashError;
                                }
                            }
                            stream_cksum_out = Some((*alg, got));
                        } else if trailer_cksum.is_some() {
                            failure = Some(PipelineFailure::BadRequest(
                                "InvalidRequest",
                                "A trailing checksum was provided without declaring x-amz-trailer / checksum algorithm.".to_string(),
                            ));
                            break 'drain crate::fsm::PartPipelineEvent::HashError;
                        }
                        if let Some(ref want_md5) = content_md5_hdr {
                            if let Some(m) = md5.as_ref() {
                                let raw: [u8; 16] = m.clone().finalize().into();
                                if crate::digest::base64_encode(&raw) != *want_md5 {
                                    failure = Some(PipelineFailure::BadRequest(
                                        "BadDigest",
                                        "The Content-MD5 you specified did not match what we received.".to_string(),
                                    ));
                                    break 'drain crate::fsm::PartPipelineEvent::HashError;
                                }
                            }
                        }
                        if let Some(sender) = tx.take() {
                            let sent_tail = if !cur_buf.is_empty() {
                                sender.send(PartMsg::Data(std::mem::take(&mut cur_buf))).await.is_ok()
                            } else {
                                drop(std::mem::take(&mut cur_buf));
                                true
                            };
                            if sent_tail {
                                let _ = sender.send(PartMsg::Finish).await;
                            }
                        }
                        drop(recycle_rx.take());
                        let Some(task) = writer_task.take() else {
                            return Ok(internal_error_response(key, "the part writer task was already joined"));
                        };
                        match task.await {
                            Ok(Ok(Some(p))) => {
                                staged_path = Some(p);
                                crate::fsm::PartPipelineEvent::Drained
                            }
                            Ok(Ok(None)) => {
                                failure = Some(PipelineFailure::Internal("could not store the part: writer closed early".to_string()));
                                crate::fsm::PartPipelineEvent::WriteError
                            }
                            Ok(Err(("IncompleteBody", msg))) => {
                                failure = Some(PipelineFailure::BadRequest("IncompleteBody", msg));
                                crate::fsm::PartPipelineEvent::LengthMismatch
                            }
                            Ok(Err((_, msg))) => {
                                failure = Some(PipelineFailure::Internal(msg));
                                crate::fsm::PartPipelineEvent::WriteError
                            }
                            Err(e) => {
                                failure = Some(PipelineFailure::Internal(format!("part writer failed: {:?}", e)));
                                crate::fsm::PartPipelineEvent::WriteError
                            }
                        }
                    };
                    pipe_state = match crate::fsm::part_pipeline_step(pipe_state, ev) {
                        Ok(next) => next,
                        Err(r) => {
                            failure.get_or_insert_with(|| PipelineFailure::Internal(r.why.to_string()));
                            crate::fsm::PartPipelineState::Failed
                        }
                    };
                }
                crate::fsm::PartPipelineState::Failed => {
                    drop(tx.take());
                    drop(recycle_rx.take());
                    drop(std::mem::take(&mut cur_buf));
                    if let Some(t) = writer_task.take() {
                        let _ = t.await;
                    }
                    return match failure.take().unwrap_or_else(|| PipelineFailure::Internal("streamed UploadPart failed".to_string())) {
                        PipelineFailure::Timeout => Ok(request_timeout_response(key)),
                        PipelineFailure::Hyper(e) => Err(e),
                        PipelineFailure::ChunkDecode(e) => {
                            drain_body(&mut body, 64 << 20).await;
                            let status = if e == "SignatureDoesNotMatch" {
                                StatusCode::FORBIDDEN
                            } else {
                                StatusCode::BAD_REQUEST
                            };
                            Ok(Response::builder()
                                .status(status)
                                .header(CONTENT_TYPE, "application/xml")
                                .body(full_body(Bytes::from(s3_error_xml(e, "Error decoding chunked body", key, "req-up-part"))))
                                .or_500())
                        }
                        PipelineFailure::BadRequest(code, msg) => Ok(bad_request(code, &msg, key)),
                        PipelineFailure::Internal(msg) => Ok(internal_error_response(key, &msg)),
                    };
                }
                crate::fsm::PartPipelineState::Done => break,
            }
        }
        let Some(staged_path) = staged_path else {
            return Ok(internal_error_response(key, "the part pipeline finished without a staged file"));
        };
        let raw_md5: [u8; 16] = if let Some(eh) = sse_etag.take() {
            let _ = md5.take();
            eh.finish()
        } else {
            match md5.take() {
                Some(h) => h.finalize().into(),
                None => return Ok(internal_error_response(key, "the part's MD5 hasher was already taken")),
            }
        };
        let (hi, lo) = super::md5_halves(&raw_md5);
        let hex: String = raw_md5.iter().map(|b| format!("{:02x}", b)).collect();
        return Ok(
            match state.multipart.upload_part(upload_id, part_num, 0, len, raw_md5, hi, lo, hex.clone(), Some(staged_path)) {
                Ok(_) => {
                    let mut b = with_sse_headers(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(ETAG, format!("\"{}\"", hex))
                            .header(CONTENT_LENGTH, "0"),
                        upload_sse.as_ref().map(|(a, _)| a),
                    );
                    if let Some((alg, val)) = stream_cksum_out {
                        state.multipart.set_part_checksum(upload_id, part_num, alg, val.clone());
                        b = b.header(alg.header_name(), val);
                    }
                    b.body(empty_body()).or_500()
                }
                Err(err) => {
                    let status = if err == "NoSuchUpload" {
                        StatusCode::NOT_FOUND
                    } else {
                        StatusCode::BAD_REQUEST
                    };
                    Response::builder()
                        .status(status)
                        .header(CONTENT_TYPE, "application/xml")
                        .body(full_body(Bytes::from(s3_error_xml(err, "Failed to upload part", key, "req-up-part"))))
                        .or_500()
                }
            },
        );
    }
    let (raw_bytes, _body_guard) = match read_body_admitted(&state.body_budget, &state.work, body, MAX_OBJECT_BODY + CHUNK_FRAMING_SLACK, declared_len, state.body_idle_timeout(), path).await? {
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
    if !is_chunked {
        if let Some(exp) = declared_len {
            if (raw_bytes.len() as u64) < exp {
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
                let xml = s3_error_xml(e, "Error decoding chunked body", key, "req-up-part");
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
    let trailer_promised = signed_headers.contains_key("x-amz-trailer");
    if trailer_promised && buf_trailer_cksum.is_none() {
        return Ok(bad_request(
            "BadDigest",
            "The declared x-amz-trailer checksum was not provided in the chunked body.",
            key,
        ));
    }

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
    if let Some(ref want_md5) = content_md5_hdr {
        let (_, _, _, plain_raw_md5) = compute_md5(&decoded_bytes);
        if crate::digest::base64_encode(&plain_raw_md5) != *want_md5 {
            return Ok(bad_request("BadDigest", "The Content-MD5 you specified did not match what we received.", key));
        }
    }
    let (hi, lo, hex, raw_md5, write_bytes) = if let Some((ref attr, ref dek)) = upload_sse {
        let upload_b_id = state.multipart.upload_bucket_id(upload_id).unwrap_or(0);
        let chunk_ctx = crate::sse::SseObjectContext::new(
            upload_b_id,
            key,
            attr.chunk_aad_version_id(0),
        );
        let part_prefix = match crate::sse::random_bytes::<8>() {
            Ok(p) => p,
            Err(e) => return Ok(internal_error_response(key, &format!("SSE init failed: {}", e))),
        };
        let (ct, _) =
            match crate::sse::encrypt_full_awe2(dek, &chunk_ctx, part_prefix, part_num, &decoded_bytes) {
                Ok(r) => r,
                Err(e) => return Ok(internal_error_response(key, &format!("SSE encrypt failed: {}", e))),
            };
        let (hi, lo, hex, raw_md5) = if attr.uses_opaque_etag() {
            let raw_md5 = crate::sse::ssec_part_etag(dek, part_num, &decoded_bytes);
            let (hi, lo) = super::md5_halves(&raw_md5);
            let hex: String = raw_md5.iter().map(|b| format!("{:02x}", b)).collect();
            (hi, lo, hex, raw_md5)
        } else {
            compute_md5(&decoded_bytes)
        };
        (hi, lo, hex, raw_md5, Bytes::from(ct))
    } else {
        let (hi, lo, hex, raw_md5) = compute_md5(&decoded_bytes);
        (hi, lo, hex, raw_md5, decoded_bytes.clone())
    };
    let plain_len = decoded_bytes.len() as u64;
    let mp_for_task = Arc::clone(&state.multipart);
    let uid_for_task = upload_id.to_string();
    let staged_path = match tokio::task::spawn_blocking(move || {
        mp_for_task.write_staged_part(&uid_for_task, part_num, &write_bytes)
    })
    .await
    {
        Ok(Ok(p)) => Some(p),
        Ok(Err(e)) => return Ok(internal_error_response(key, &format!("could not store the part: {}", e))),
        Err(e) => return Ok(internal_error_response(key, &format!("part write task failed: {}", e))),
    };
    let vol_offset = 0;

    match state.multipart.upload_part(
        upload_id,
        part_num,
        vol_offset,
        plain_len,
        raw_md5,
        hi,
        lo,
        hex.clone(),
        staged_path,
    ) {
        Ok(_) => {
            let mut b = with_sse_headers(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(ETAG, format!("\"{}\"", hex))
                    .header(CONTENT_LENGTH, "0"),
                upload_sse.as_ref().map(|(a, _)| a),
            );
            if let Some((alg, val)) = buf_cksum_out {
                state.multipart.set_part_checksum(upload_id, part_num, alg, val.clone());
                b = b.header(alg.header_name(), val);
            }
            Ok(b.body(empty_body()).or_500())
        }
        Err(err) => {
            let xml = s3_error_xml(err, "Failed to upload part", key, "req-up-part");
            let status = if err == "NoSuchUpload" {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_REQUEST
            };
            Ok(Response::builder()
                .status(status)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
pub async fn complete_multipart_upload(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    key: &str,
    path: &str,
    query_map: &HashMap<String, String>,
    headers: &HeaderMap,
    body: hyper::body::Incoming,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let upload_id = &query_map["uploadId"];
    let req_sse = match crate::sse::parse_write_sse_request(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let (body_bytes, _body_guard) = match read_body_verified(&state.body_budget, &state.work, headers, body, MAX_XML_BODY, None, state.body_idle_timeout(), path).await? {
        Ok(b) => b,
        Err(resp) => return Ok(resp),
    };
    let body_str = match std::str::from_utf8(&body_bytes) {
        Ok(s) => s,
        Err(_) => {
            return Ok(bad_request(
                "MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema",
                key,
            ));
        }
    };
    let parsed_parts = match crate::request_xml::parse_complete_multipart(body_str) {
        Ok(p) => p,
        Err(r) => {
            let xml = s3_error_xml(r.code, r.why, key, "req-cmp-part");
            return Ok(Response::builder()
                .status(StatusCode::from_u16(r.status).unwrap_or(StatusCode::BAD_REQUEST))
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    };
    // Release the XML body admission guard immediately after parsing so downstream streaming
    // FULL_OBJECT checksum work cannot deadlock against our own XML BodyBudget hold (F-02, #884).
    drop(body_bytes);
    drop(_body_guard);
    let upload_complete_meta = state.multipart.upload_complete_info(upload_id);
    let upload_info = upload_complete_meta.as_ref().map(|(alg, ct, _, _)| (*alg, ct.clone()));
    let upload_attrs = upload_complete_meta.as_ref().map(|(_, _, _, attrs)| attrs.clone());
    let upload_tags = upload_complete_meta.and_then(|(_, _, tags, _)| tags);
    let expected_alg = upload_info.as_ref().and_then(|(alg, _)| *alg);
    let mut declared_parts: Vec<(u32, String, Option<String>)> = Vec::with_capacity(parsed_parts.len());
    for p in parsed_parts {
        let ck = expected_alg.and_then(|alg| match alg {
            crate::checksum::ChecksumAlgorithm::Crc32 => p.checksum_crc32.clone(),
            crate::checksum::ChecksumAlgorithm::Crc32c => p.checksum_crc32c.clone(),
            crate::checksum::ChecksumAlgorithm::Crc64Nvme => p.checksum_crc64nvme.clone(),
            crate::checksum::ChecksumAlgorithm::Sha1 => p.checksum_sha1.clone(),
            crate::checksum::ChecksumAlgorithm::Sha256 => p.checksum_sha256.clone(),
        });
        if let Some(last) = declared_parts.last_mut().filter(|(n, _, _)| *n == p.part_number) {
            last.1 = p.etag;
            last.2 = ck;
        } else {
            declared_parts.push((p.part_number, p.etag, ck));
        }
    }

    if state.multipart.validate_upload_target(upload_id, bucket, key).is_err() {
        let xml = s3_error_xml("NoSuchUpload", "The specified upload does not exist.", key, "req-cmp-part");
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    if let Some(cached) = state.multipart.get_completed_result(upload_id) {
        if cached.bucket == bucket && cached.key == key {
            let xml = complete_multipart_upload_result_xml_with_checksum(
                &cached.bucket,
                &cached.key,
                &cached.composite_etag,
                &cached.location,
                cached.checksum.as_ref().map(|(a, ct, v)| (*a, ct.as_str(), v.as_str())),
            );
            let mut resp = with_sse_header_pairs(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(ETAG, format!("\"{}\"", cached.composite_etag)),
                &cached.sse_headers,
            );
            if let Some(ref v) = cached.version_id {
                resp = resp.header("x-amz-version-id", v.as_str());
            }
            if let Some((alg, ref ct, ref val)) = cached.checksum {
                resp = resp.header(alg.header_name(), val.as_str()).header("x-amz-checksum-type", ct.as_str());
            }
            for (k, v) in &cached.notary_headers {
                resp = resp.header(*k, v.as_str());
            }
            return Ok(resp.body(full_body(Bytes::from(xml))).or_500());
        }
    }

    if let Some(pending) = state.multipart.get_pending_notary_complete(upload_id) {
        if pending.bucket == bucket && pending.key == key {
            let _key_guard = state.lock_key(pending.b_id, &pending.key).await;
            if let Some(cached) = state.multipart.get_completed_result(upload_id) {
                let xml = complete_multipart_upload_result_xml_with_checksum(
                    &cached.bucket,
                    &cached.key,
                    &cached.composite_etag,
                    &cached.location,
                    cached.checksum.as_ref().map(|(a, ct, v)| (*a, ct.as_str(), v.as_str())),
                );
                let mut resp = with_sse_header_pairs(
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(CONTENT_TYPE, "application/xml")
                        .header(ETAG, format!("\"{}\"", cached.composite_etag)),
                    &cached.sse_headers,
                );
                if let Some(ref v) = cached.version_id {
                    resp = resp.header("x-amz-version-id", v.as_str());
                }
                if let Some((alg, ref ct, ref val)) = cached.checksum {
                    resp = resp
                        .header(alg.header_name(), val.as_str())
                        .header("x-amz-checksum-type", ct.as_str());
                }
                for (k, v) in &cached.notary_headers {
                    resp = resp.header(*k, v.as_str());
                }
                return Ok(resp.body(full_body(Bytes::from(xml))).or_500());
            }
            if state.sample_clock().1 {
                return Ok(crate::s3_api::clock_guard_frozen_response(key));
            }
            let _notary_flight = state.begin_notary_write_flight();
            let notary_headers = match state.issue_object_notary_receipt_for_commit(
                pending.b_id,
                &pending.bucket,
                &pending.key,
                pending.committed_vid_u64,
                &pending.plain_sha256,
                pending.total_size,
                &pending.attrs,
                pending.manifest_vol_id,
                pending.manifest_local_off,
                pending.manifest_crc32c,
            ) {
                Ok(h) => h,
                Err(e) => {
                    return Ok(internal_error_response(
                        key,
                        &format!("multipart object committed on disk, but WORM notary receipt retry failed: {}", e),
                    ));
                }
            };
            let result = crate::multipart::CompletedUploadResult {
                bucket: pending.bucket.clone(),
                key: pending.key.clone(),
                composite_etag: pending.composite_etag.clone(),
                location: pending.location.clone(),
                version_id: pending.version_id.clone(),
                checksum: pending.checksum.clone(),
                sse_headers: pending.sse_headers.clone(),
                notary_headers: notary_headers.clone(),
            };
            state.multipart.promote_pending_notary_complete(upload_id, result.clone());
            let xml = complete_multipart_upload_result_xml_with_checksum(
                &result.bucket,
                &result.key,
                &result.composite_etag,
                &result.location,
                result.checksum.as_ref().map(|(a, ct, v)| (*a, ct.as_str(), v.as_str())),
            );
            let mut resp = with_sse_header_pairs(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(ETAG, format!("\"{}\"", result.composite_etag)),
                &result.sse_headers,
            );
            if let Some(ref v) = result.version_id {
                resp = resp.header("x-amz-version-id", v.as_str());
            }
            if let Some((alg, ref ct, ref val)) = result.checksum {
                resp = resp
                    .header(alg.header_name(), val.as_str())
                    .header("x-amz-checksum-type", ct.as_str());
            }
            for (k, v) in notary_headers {
                resp = resp.header(k, v);
            }
            return Ok(resp.body(full_body(Bytes::from(xml))).or_500());
        }
    }

    let complete_sse = match check_upload_sse_async(
        &state,
        upload_id,
        crate::multipart::UploadSseOp::Complete,
        &req_sse,
        key,
        "req-cmp-part",
    )
    .await
    {
        Ok(s) => s,
        Err(resp) => return Ok(*resp),
    };
    let declared_pairs: Vec<(u32, String)> = declared_parts.iter().map(|(n, e, _)| (*n, e.clone())).collect();
    match state.multipart.prepare_complete(upload_id, &declared_pairs) {
        Ok((composite_etag, total_size, extents)) => {
            let final_cksum: Option<(crate::checksum::ChecksumAlgorithm, String, String)> = if let Some((Some(alg), cksum_type_opt)) = upload_info {
                let cksum_type = cksum_type_opt.unwrap_or_else(|| "COMPOSITE".to_string());
                let mut part_raws = Vec::with_capacity(extents.len());
                for (idx, ext) in extents.iter().enumerate() {
                    let Some((_, ref recorded)) = ext.checksum else {
                        return Ok(bad_request("InvalidRequest", "Missing part checksum for multipart upload.", key));
                    };
                    if let Some(ref decl) = declared_parts[idx].2 {
                        if decl != recorded {
                            return Ok(bad_request("InvalidRequest", "Part checksum in CompleteMultipartUpload does not match uploaded part.", key));
                        }
                    }
                    let Some(raw) = crate::checksum::base64_decode(recorded) else {
                        return Ok(bad_request("InvalidRequest", "Invalid recorded part checksum.", key));
                    };
                    part_raws.push(raw);
                }
                let computed = if cksum_type == "FULL_OBJECT" {
                    let stream_charge = crate::stream_read::read_chunk()
                        .max(crate::sse::AWE1_CHUNK_STORED + crate::sse::AWE1_CHUNK_PLAIN)
                        .max(crate::volume::STREAM_CHUNK) as u64;
                    let stream_guard = match state.body_budget.acquire_async(stream_charge).await {
                        Ok(g) => g,
                        Err(_) => {
                            return Ok(crate::s3_api::slow_down_response(
                                key,
                                "Please reduce your request rate; in-flight body memory budget exhausted.",
                            ));
                        }
                    };
                    let state_c = Arc::clone(&state);
                    let extents_c = extents.clone();
                    let key_c = key.to_string();
                    let sse_c = complete_sse.as_ref().map(|(a, d)| (a.clone(), d.clone()));
                    let res = tokio::task::spawn_blocking(move || -> Result<String, crate::volume::VolumeError> {
                        let budget_guard = stream_guard;
                        let mut full_hasher = crate::checksum::Checksum::new(alg);
                        let chunk_len = crate::stream_read::read_chunk();
                        let mut buf = vec![0u8; chunk_len];
                        for (idx, ext) in extents_c.iter().enumerate() {
                            if let Some((ref sse_attr, ref dek)) = sse_c {
                                let actual_pn = crate::sse::part_number_from_staged_path(
                                    ext.staged_path.as_deref(),
                                    (idx + 1) as u32,
                                );
                                state_c.hash_encrypted_part_streaming(
                                    b_id,
                                    &key_c,
                                    0,
                                    ext,
                                    actual_pn,
                                    sse_attr,
                                    dek,
                                    &budget_guard,
                                    &mut full_hasher,
                                )?;
                                continue;
                            }
                            if total_size <= crate::s3_api::VERIFY_WHILE_SENDING_MIN
                                && ext.part_size <= crate::s3_api::VERIFY_WHILE_SENDING_MIN
                            {
                                let bytes = state_c.part_bytes(b_id, ext)?;
                                full_hasher.update(&bytes);
                                continue;
                            }
                            if let Some(ref path) = ext.staged_path {
                                let file = std::fs::File::open(path)?;
                                let mut pos = 0u64;
                                while pos < ext.part_size {
                                    let n = (chunk_len as u64).min(ext.part_size - pos) as usize;
                                    state_c.work.disk_read();
                                    crate::direct_io::read_exact_at(&file, pos, &mut buf[..n])?;
                                    full_hasher.update(&buf[..n]);
                                    pos += n as u64;
                                }
                            } else {
                                state_c.hash_part_unmapped_streaming(
                                    b_id,
                                    &key_c,
                                    ext,
                                    &budget_guard,
                                    &mut full_hasher,
                                )?;
                            }
                        }
                        Ok(full_hasher.finish_base64())
                    })
                    .await;
                    match res {
                        Ok(Ok(v)) => v,
                        Ok(Err(e)) => return Ok(internal_error_response(key, &format!("could not read part for checksum: {:?}", e))),
                        Err(e) => return Ok(internal_error_response(key, &format!("checksum task failed: {:?}", e))),
                    }
                } else {
                    crate::checksum::composite(alg, &part_raws)
                };
                if let Some(hdr_val) = headers.get(alg.header_name()).and_then(|v| v.to_str().ok()) {
                    if hdr_val.trim() != computed {
                        return Ok(bad_request("BadDigest", "The checksum you specified did not match what we received.", key));
                    }
                }
                Some((alg, cksum_type, computed))
            } else {
                None
            };
            let mut attrs = upload_attrs.clone().unwrap_or_default();
            if let Some((ref sse_attr, _)) = complete_sse {
                attrs.set_sse(&sse_attr.with_plaintext_size(total_size));
            }
            if matches!(attrs.retention(), Ok(None)) {
                if let Some(dr) = state.bucket_object_lock(b_id).and_then(|c| c.default_retention) {
                    let (now_ns, _clock_frozen) = state.sample_clock();
                    let now_sec = now_ns / 1_000_000_000;
                    let ret = crate::object_lock::compute_default_retention(dr, now_ns);
                    if let Err(r) = crate::fsm::lock_step(
                        crate::fsm::Lock::default(),
                        crate::fsm::LockEvent::PutRetention {
                            mode: ret.mode,
                            until: ret.retain_until_epoch,
                            bypass_governance: false,
                        },
                        now_sec,
                    ) {
                        return Ok(bad_request(r.code, r.why, key));
                    }
                    attrs.set_retention(Some(&ret));
                }
            }
            let mp_is_notarized = state.is_notary_enabled()
                && attrs
                    .retention()
                    .ok()
                    .flatten()
                    .is_some_and(|r| r.mode == crate::fsm::RetentionMode::Compliance);
            if mp_is_notarized && state.sample_clock().1 {
                return Ok(crate::s3_api::clock_guard_frozen_response(key));
            }
            let mp_plain_sha256: Option<String> = if mp_is_notarized {
                let stream_charge = crate::stream_read::read_chunk()
                    .max(crate::sse::AWE1_CHUNK_STORED + crate::sse::AWE1_CHUNK_PLAIN)
                    .max(crate::volume::STREAM_CHUNK) as u64;
                let stream_guard = match state.body_budget.acquire_async(stream_charge).await {
                    Ok(g) => g,
                    Err(_) => {
                        return Ok(crate::s3_api::slow_down_response(
                            key,
                            "Please reduce your request rate; in-flight body memory budget exhausted.",
                        ));
                    }
                };
                let state_c = Arc::clone(&state);
                let extents_c = extents.clone();
                let key_c = key.to_string();
                let sse_c = complete_sse.clone();
                let res = tokio::task::spawn_blocking(move || -> Result<String, crate::volume::VolumeError> {
                    let budget_guard = stream_guard;
                    let mut full_hasher = crate::checksum::Checksum::new(crate::checksum::ChecksumAlgorithm::Sha256);
                    let chunk_len = crate::stream_read::read_chunk();
                    let mut buf = vec![0u8; chunk_len];
                    for (idx, ext) in extents_c.iter().enumerate() {
                        if let Some((ref sse_attr, ref dek)) = sse_c {
                            let actual_pn = crate::sse::part_number_from_staged_path(
                                ext.staged_path.as_deref(),
                                (idx + 1) as u32,
                            );
                            state_c.hash_encrypted_part_streaming(
                                b_id,
                                &key_c,
                                0,
                                ext,
                                actual_pn,
                                sse_attr,
                                dek,
                                &budget_guard,
                                &mut full_hasher,
                            )?;
                            continue;
                        }
                        if let Some(ref path) = ext.staged_path {
                            let file = std::fs::File::open(path)?;
                            let mut pos = 0u64;
                            while pos < ext.part_size {
                                let n = (chunk_len as u64).min(ext.part_size - pos) as usize;
                                state_c.work.disk_read();
                                crate::direct_io::read_exact_at(&file, pos, &mut buf[..n])?;
                                full_hasher.update(&buf[..n]);
                                pos += n as u64;
                            }
                        } else {
                            state_c.hash_part_unmapped_streaming(
                                b_id,
                                &key_c,
                                ext,
                                &budget_guard,
                                &mut full_hasher,
                            )?;
                        }
                    }
                    let b64 = full_hasher.finish_base64();
                    let raw = crate::checksum::base64_decode(&b64).ok_or(crate::volume::VolumeError::CorruptIndex)?;
                    Ok(crate::s3_api::hex_lower_bytes(&raw))
                })
                .await;
                match res {
                    Ok(Ok(hex)) => Some(hex),
                    Ok(Err(e)) => return Ok(internal_error_response(key, &format!("could not hash multipart plaintext for notary: {:?}", e))),
                    Err(e) => return Ok(internal_error_response(key, &format!("multipart notary hash task failed: {:?}", e))),
                }
            } else {
                None
            };
            let part_sizes: Vec<u64> = extents.iter().map(|e| e.part_size).collect();
            attrs.set_part_sizes(&part_sizes);
            if let Some((alg, ref ct, ref val)) = final_cksum {
                attrs.set_checksum(alg, ct, val);
            }
            if let Some(ref tag_set) = upload_tags {
                if !tag_set.tags.is_empty() {
                    attrs.set(crate::attrs::TAG_TAGGING, &crate::attrs::encode_tags(tag_set));
                }
            }
            let mut attrs_bytes = match attrs.encode() {
                Ok(b) => b,
                Err(_) => {
                    return Ok(bad_request(
                        "MetadataTooLarge",
                        "Your metadata headers exceed the maximum allowed metadata size.",
                        key,
                    ));
                }
            };
            let attrs_flag = if attrs_bytes.is_empty() { 0 } else { crate::meta_index::FLAG_ATTRS };

            let hex_prefix = composite_etag.split('-').next().unwrap_or("");
            let hi = u64::from_str_radix(hex_prefix.get(0..16).unwrap_or("0"), 16).unwrap_or(0);
            let lo = u64::from_str_radix(hex_prefix.get(16..32).unwrap_or("0"), 16).unwrap_or(0);
            let is_kms_complete = matches!(
                complete_sse.as_ref(),
                Some((crate::sse::SseAttr::SseKms { .. }, _))
            );
            let (_key_guard, stamp, prebound_kms_sse) = if is_kms_complete {
                let Some((ref sse_attr, ref dek)) = complete_sse else {
                    unreachable!();
                };
                let kms_provider = state.kms_provider();
                let mut acquired = None;
                for _attempt in 0..3 {
                    let reserved = state.reserve_version_stamp(b_id, key);
                    let final_version_id =
                        super::object::effective_version_id_for_stamp(reserved);
                    let final_ctx = crate::sse::SseObjectContext::new(b_id, key, final_version_id);
                    let final_sse = match crate::kms::rebind_sse_for_commit_async(
                        sse_attr,
                        dek,
                        &req_sse,
                        state.sse_master_key.as_deref(),
                        kms_provider.as_ref(),
                        &state.kms_metrics,
                        &final_ctx,
                        total_size,
                    )
                    .await
                    {
                        Ok(a) => a,
                        Err(e) => return Ok(sse_error_response(e, key, false)),
                    };
                    let guard = state.lock_key(b_id, key).await;
                    if state.validate_reserved_version_stamp(b_id, key, reserved) {
                        acquired = Some((guard, reserved, Some(final_sse)));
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
                            "req-complete",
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
                (guard, stamp, None)
            };
            if mp_is_notarized && state.sample_clock().1 {
                return Ok(crate::s3_api::clock_guard_frozen_response(key));
            }
            let _notary_flight = if mp_is_notarized {
                state.begin_notary_write_flight()
            } else {
                None
            };
            if let Some(resp) = super::object::check_write_precondition(&state, b_id, key, headers) {
                return Ok(resp);
            }
            let reservation = match crate::meta_index::CapacityReservation::acquire(&state.engine, b_id, key.as_bytes()) {
                Ok(r) => r,
                Err(code) => return Ok(engine_error_response(code, key)),
            };
            let final_version_id = super::object::effective_version_id_for_stamp(stamp);
            if let Some(final_sse) = prebound_kms_sse {
                attrs.set_sse(&final_sse);
                attrs_bytes = match attrs.encode() {
                    Ok(b) => b,
                    Err(_) => {
                        return Ok(bad_request(
                            "MetadataTooLarge",
                            "Your metadata headers exceed the maximum allowed metadata size.",
                            key,
                        ));
                    }
                };
            } else if let Some((ref sse_attr, ref dek)) = complete_sse {
                let final_ctx = crate::sse::SseObjectContext::new(b_id, key, final_version_id);
                let final_sse = match sse_attr.rebind_for_commit(
                    dek,
                    &req_sse,
                    state.sse_master_key.as_deref(),
                    state.sse_kms_store.as_deref(),
                    &final_ctx,
                    total_size,
                ) {
                    Ok(a) => a,
                    Err(e) => return Ok(sse_error_response(e, key, false)),
                };
                attrs.set_sse(&final_sse);
                attrs_bytes = match attrs.encode() {
                    Ok(b) => b,
                    Err(_) => {
                        return Ok(bad_request(
                            "MetadataTooLarge",
                            "Your metadata headers exceed the maximum allowed metadata size.",
                            key,
                        ));
                    }
                };
            }
            let complete_claim = match state.multipart.try_claim_complete(upload_id) {
                Ok(c) => c,
                Err(code) => {
                    let xml = s3_error_xml(code, "The upload was aborted or completed while this request ran.", key, "req-complete");
                    return Ok(Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .header(CONTENT_TYPE, "application/xml")
                        .body(full_body(Bytes::from(xml)))
                        .or_500());
                }
            };
            let manifest = Bytes::from(encode_extents_manifest(&state.multipart.staging_dir, total_size, &extents));
            let old_info = state
                .engine
                .read()
                .get_object(b_id, key.as_bytes())
                .ok()
                .map(|m| (m.vol_offset, m.size, unpack_flags(m.bucket_flags)));
            let created_ns = stamp.map(|s| s.1).unwrap_or_else(|| state.unversioned_write_ts(b_id, key));
            let (hi, lo, composite_etag) = if state.etag_mode == crate::EtagMode::WriteUnique {
                let (whi, wlo) = match state.finalize_write_etag(b_id, key, created_ns, hi, lo) {
                    Ok(pair) => pair,
                    Err(e) => return Ok(internal_error_response(key, &format!("could not derive ETag: {}", e))),
                };
                let hex = crate::s3_api::md5_to_etag_hex(whi, wlo);
                (whi, wlo, format!("{}-{}", hex, extents.len()))
            } else {
                (hi, lo, composite_etag)
            };
            let mp_flags = AWAN_FLAG_ACTIVE | AWAN_FLAG_MULTIPART | attrs_flag | stamp.map_or(0, |s| s.0);
            let ec_vid = crate::ops::object::ec_version_id_for_stamp(stamp);
            if let Some(ref pool) = state.pool {
                if total_size >= pool.erasure_threshold() && complete_sse.is_none() {
                    let k = pool.erasure_config().data_shards;
                    if pool.drives_online() < k {
                        return Ok(crate::s3_api::service_unavailable_response(
                            key,
                            &format!("insufficient online pool drives for erasure coding: need {}", k),
                        ));
                    }
                }
            }
            // A manifest whole in the volume is replayed by recovery as the object, and it
            // points at the parts: the upload is committed and indexed as on success, then the
            // request answers 500 (#184, owner decision 4B). A retried Complete gets the
            // recorded result.
            let (manifest_offset, late) = match state
                .store_payload_with(b_id, key, &attrs_bytes, &manifest, mp_flags, hi, lo, Some(created_ns))
                .await
            {
                Ok(off) => (off, None),
                Err(e) => match S3ServiceState::late_record(&e) {
                    Some((off, _)) => (off, Some(e)),
                    None => return Ok(internal_error_response(key, &format!("could not record the multipart object: {:?}", e))),
                },
            };
            state.payload_cache.remove(b_id, manifest_offset);
            if let Some(ref pool) = state.pool {
                if total_size >= pool.erasure_threshold() && complete_sse.is_none() {
                    let state_ref = &state;
                    if let Err(e) = pool.write_ec_object_from_parts_version(
                        b_id,
                        key,
                        ec_vid,
                        &extents,
                        total_size,
                        hi,
                        lo,
                        composite_etag.clone(),
                        created_ns,
                        mp_flags,
                        manifest_offset,
                        |ext| {
                            state_ref
                                .part_bytes(b_id, ext)
                                .map_err(|err| std::io::Error::other(format!("{:?}", err)))
                        },
                    ) {
                        state
                            .rollback_orphan_ec_needle(b_id, key, stamp, old_info.is_some(), created_ns)
                            .await;
                        return Ok(crate::s3_api::service_unavailable_response(
                            key,
                            &format!("could not stripe multipart object across pool drives: {}", e),
                        ));
                    }
                } else if ec_vid.is_none() || ec_vid.as_deref() == Some("null") {
                    pool.delete_ec_object_version(b_id, key, ec_vid.as_deref(), created_ns);
                }
            }
            if let Err(code) = complete_claim.commit(extents.clone()) {
                let xml = s3_error_xml(code, "The upload was aborted or completed while this request ran.", key, "req-complete");
                return Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(full_body(Bytes::from(xml)))
                    .or_500());
            }
            let mut version_id = None;
            let mut committed_vid_u64 = 0u64;
            if let Some((extra, ts)) = stamp {
                match finish_version_put(
                    &state,
                    b_id,
                    key,
                    ts,
                    mp_flags,
                    manifest_offset,
                    total_size,
                    hi,
                    lo,
                    extents.len() as u16,
                    reservation,
                    crate::events::CommitKind::MultipartComplete,
                    &composite_etag,
                    late.is_none(),
                ) {
                    Ok(v) => {
                        if extra & crate::meta_index::FLAG_NULL_ID == 0 {
                            version_id = Some(v);
                            committed_vid_u64 = ts;
                        }
                    }
                    Err(r) => return Ok(r),
                }
            } else {
                if let Err(code) = state.commit_unversioned_put(
                    b_id,
                    bucket,
                    key,
                    manifest_offset,
                    total_size,
                    hi,
                    lo,
                    extents.len() as u16,
                    mp_flags,
                    created_ns,
                    old_info,
                    crate::events::CommitKind::MultipartComplete,
                    &composite_etag,
                    late.is_none(),
                    reservation,
                ) {
                    return Ok(engine_error_response(code, key));
                }
            }

            let sse_headers = complete_sse
                .as_ref()
                .map(|(a, _)| a.response_headers())
                .unwrap_or_default();
            let location = format!("http://127.0.0.1:9000/{}/{}", bucket, key);
            if let Some(e) = late {
                state.multipart.record_completed_result(
                    upload_id,
                    crate::multipart::CompletedUploadResult {
                        bucket: bucket.to_string(),
                        key: key.to_string(),
                        composite_etag: composite_etag.clone(),
                        location: location.clone(),
                        version_id: version_id.clone(),
                        checksum: final_cksum.clone(),
                        sse_headers,
                        notary_headers: Vec::new(),
                    },
                );
                return Ok(internal_error_response(key, &format!("could not record the multipart object: {:?}", e)));
            }
            let notary_headers = if let Some(ref sha_hex) = mp_plain_sha256 {
                let (vol_id, local_off, crc) = match state.needle_provenance(b_id, manifest_offset) {
                    Ok(p) => p,
                    Err(e) => {
                        return Ok(internal_error_response(
                            key,
                            &format!("could not read multipart manifest provenance for notary: {:?}", e),
                        ));
                    }
                };
                match state.issue_object_notary_receipt_for_commit(
                    b_id,
                    bucket,
                    key,
                    committed_vid_u64,
                    sha_hex,
                    total_size,
                    &attrs,
                    vol_id,
                    local_off,
                    crc,
                ) {
                    Ok(h) => h,
                    Err(e) => {
                        state.multipart.record_pending_notary_complete(
                            upload_id,
                            crate::multipart::PendingNotaryComplete {
                                b_id,
                                bucket: bucket.to_string(),
                                key: key.to_string(),
                                composite_etag: composite_etag.clone(),
                                location: location.clone(),
                                version_id: version_id.clone(),
                                committed_vid_u64,
                                plain_sha256: sha_hex.clone(),
                                total_size,
                                attrs: attrs.clone(),
                                manifest_vol_id: vol_id,
                                manifest_local_off: local_off,
                                manifest_crc32c: crc,
                                checksum: final_cksum.clone(),
                                sse_headers: sse_headers.clone(),
                            },
                        );
                        return Ok(internal_error_response(
                            key,
                            &format!("multipart object committed on disk, but WORM notary receipt failed: {}", e),
                        ));
                    }
                }
            } else {
                Vec::new()
            };

            state.multipart.record_completed_result(
                upload_id,
                crate::multipart::CompletedUploadResult {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    composite_etag: composite_etag.clone(),
                    location: location.clone(),
                    version_id: version_id.clone(),
                    checksum: final_cksum.clone(),
                    sse_headers,
                    notary_headers: notary_headers.clone(),
                },
            );
            let xml = complete_multipart_upload_result_xml_with_checksum(
                bucket,
                key,
                &composite_etag,
                &location,
                final_cksum.as_ref().map(|(a, ct, v)| (*a, ct.as_str(), v.as_str())),
            );
            let mut resp = with_sse_headers(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(ETAG, format!("\"{}\"", composite_etag)),
                complete_sse.as_ref().map(|(a, _)| a),
            );
            if let Some(v) = version_id {
                resp = resp.header("x-amz-version-id", v);
            }
            if let Some((alg, ct, val)) = final_cksum {
                resp = resp.header(alg.header_name(), val).header("x-amz-checksum-type", ct);
            }
            for (k, v) in notary_headers {
                resp = resp.header(k, v);
            }
            Ok(resp.body(full_body(Bytes::from(xml))).or_500())
        }
        Err(err) => {
            let xml = s3_error_xml(err, "CompleteMultipartUpload error", key, "req-cmp-part");
            let status = if err == "NoSuchUpload" {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_REQUEST
            };
            Ok(Response::builder()
                .status(status)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn abort_multipart_upload(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket: &str,
    key: &str,
    query_map: &HashMap<String, String>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let upload_id = &query_map["uploadId"];
    let _key_guard = state.lock_key(b_id, key).await;
    if state.multipart.validate_upload_target(upload_id, bucket, key).is_err() {
        let xml = s3_error_xml("NoSuchUpload", "The specified upload does not exist", key, "req-abort");
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    match state.multipart.abort_upload(upload_id) {
        Ok(()) => Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500()),
        Err(err) => {
            let xml = s3_error_xml(err, "NoSuchUpload", key, "req-ab-part");
            Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

#[allow(clippy::result_unit_err)] // Public parser signature asserted with Err(()) by existing tests and fuzzers
pub fn parse_copy_source_range(raw: &str) -> Result<(u64, u64), ()> {
    let rest = raw.trim().strip_prefix("bytes=").ok_or(())?;
    if rest.contains(',') {
        return Err(());
    }
    let (s_str, e_str) = rest.split_once('-').ok_or(())?;
    if s_str.is_empty()
        || e_str.is_empty()
        || !s_str.bytes().all(|b| b.is_ascii_digit())
        || !e_str.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(());
    }
    let start: u64 = s_str.parse().map_err(|_| ())?;
    let end: u64 = e_str.parse().map_err(|_| ())?;
    if start > end {
        return Err(());
    }
    Ok((start, end))
}

pub async fn upload_part_copy(
    state: Arc<S3ServiceState>,
    bucket: &str,
    key: &str,
    query_map: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Result<Response<ResponseBody>, hyper::Error> {
    let upload_id = &query_map["uploadId"];
    let part_num: u32 = match query_map["partNumber"].parse::<u32>() {
        Ok(n) if (1..=10_000).contains(&n) => n,
        _ => {
            return Ok(bad_request("InvalidArgument", "Invalid partNumber", key));
        }
    };

    if state.multipart.validate_upload_target(upload_id, bucket, key).is_err() || state.multipart.get_upload(upload_id).is_none() {
        let xml = s3_error_xml("NoSuchUpload", "The specified upload does not exist.", key, "req-upc");
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "application/xml")
            .body(full_body(Bytes::from(xml)))
            .or_500());
    }
    let dst_sse_req = match crate::sse::parse_write_sse_request(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let src_sse_key = match crate::sse::parse_copy_source_sse_c(headers) {
        Ok(k) => k,
        Err(e) => return Ok(sse_error_response(e, key, false)),
    };
    let dst_upload_sse = match check_upload_sse_async(
        &state,
        upload_id,
        crate::multipart::UploadSseOp::UploadPart,
        &dst_sse_req,
        key,
        "req-upc",
    )
    .await
    {
        Ok(s) => s,
        Err(resp) => return Ok(*resp),
    };

    let range_req = match headers.get("x-amz-copy-source-range").and_then(|v| v.to_str().ok()) {
        Some(raw) => match parse_copy_source_range(raw) {
            Ok(r) => Some(r),
            Err(()) => {
                return Ok(bad_request(
                    "InvalidArgument",
                    "The x-amz-copy-source-range value must be expressed as bytes=first-last",
                    key,
                ));
            }
        },
        None => None,
    };

    // `classify` picks UploadPartCopy only when the header is present.
    let Some(copy_source) = headers.get("x-amz-copy-source") else {
        return Ok(internal_error_response(key, "UploadPartCopy reached its handler without x-amz-copy-source"));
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
        Some((b, k)) if !b.is_empty() && !k.is_empty() => (b, k),
        _ => return Ok(bad_request("InvalidArgument", "Invalid copy source", copy_src_str)),
    };

    let (src_b_id, src_meta) = {
        let engine = state.engine.read();
        let src_b_id = match engine.lookup_bucket(src_bucket) {
            Ok(id) => id,
            Err(_) => {
                let xml = s3_error_xml("NoSuchBucket", "Source bucket does not exist", src_bucket, "req-upc");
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
                    let xml = s3_error_xml("NoSuchKey", "Source object does not exist", src_key, "req-upc");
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

    let (src_vol_offset, src_flags, src_size, src_version_id, src_facts, copied_vid, version_opt, src_view) = match (&src_vid, &src_meta) {
        (Some(vid), _) => {
            let Some(id) = crate::versions::parse_id(vid) else {
                return Ok(no_such_version(src_key, false));
            };
            let Some(v) = find_version(&state, src_b_id, src_key, Some(id)) else {
                return Ok(no_such_version(src_key, false));
            };
            if v.marker {
                return Ok(bad_request(
                    "InvalidRequest",
                    "The source of a copy request may not specifically refer to a delete marker by version id.",
                    src_key,
                ));
            }
            let facts = ObjectFacts {
                etag: version_etag(&v),
                last_modified_secs: last_modified_secs_from_ns(v.modified),
            };
            let vid_str = v.id_string();
            let view = state
                .object_view_for(src_b_id, src_key, v.id(), v.vol_offset, v.flags)
                .map(|vw| vw.attrs);
            (v.vol_offset, v.flags, v.size, v.id(), facts, Some(vid_str), Some(v), view)
        }
        (None, Some(m)) => {
            let flags = unpack_flags(m.bucket_flags);
            let is_mp = flags & AWAN_FLAG_MULTIPART != 0;
            let facts = ObjectFacts {
                etag: format_object_etag(m.etag_hi, m.etag_lo, is_mp, unpack_part_count(m.bucket_flags)),
                last_modified_secs: last_modified_secs_from_ms(m.created_at),
            };
            let target_vid = state
                .versions
                .read()
                .current(src_b_id, src_key)
                .map_or(0, |v| v.id());
            let view = state
                .object_view_for(src_b_id, src_key, target_vid, m.vol_offset, flags)
                .map(|vw| vw.attrs);
            (m.vol_offset, flags, m.size, target_vid, facts, None, None, view)
        }
        (None, None) => unreachable!(),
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

    if let Some((_, end)) = range_req {
        if src_size == 0 || end >= src_size {
            let xml = s3_error_xml(
                "InvalidRange",
                "The requested range is not satisfiable.",
                key,
                "req-upc-range",
            );
            return Ok(Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(CONTENT_TYPE, "application/xml")
                .header(CONTENT_RANGE, format!("bytes */{}", src_size))
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    }

    let copy_len = match range_req {
        Some((s, e)) => e.saturating_sub(s).saturating_add(1),
        None => src_size,
    };
    if copy_len > MAX_OBJECT_BODY {
        return Ok(crate::s3_api::entity_too_large(key, MAX_OBJECT_BODY));
    }
    let _copy_budget = match state.body_budget.acquire_async(copy_len).await {
        Ok(g) => g,
        Err(_) => {
            return Ok(crate::s3_api::slow_down_response(
                key,
                "Please reduce your request rate; in-flight body memory budget exhausted.",
            ));
        }
    };

    let part_bytes = if let (Some(ref ss), Some(ref sdek)) = (&src_sse, &src_dek) {
        let (start, len) = match range_req {
            Some((s, e)) => (s, e - s + 1),
            None => (0, src_size),
        };
        match state.read_encrypted_object_range(
            src_b_id,
            src_key,
            src_version_id,
            src_vol_offset,
            src_flags,
            ss,
            sdek,
            start,
            len,
        ) {
            Ok(b) => b,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the copy source: {:?}", e))),
        }
    } else if src_size > crate::s3_api::VERIFY_WHILE_SENDING_MIN {
        let (start, len) = match range_req {
            Some((s, e)) => (s, e - s + 1),
            None => (0, src_size),
        };
        match state.read_object_range_unmapped(src_b_id, src_key, src_vol_offset, src_size, src_flags, start, len) {
            Ok(b) => b,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the copy source: {:?}", e))),
        }
    } else {
        let bytes = match version_opt {
            Some(v) => state.read_version_bytes(src_b_id, src_key, &v),
            None => state.read_object_bytes(src_b_id, src_key, src_vol_offset, src_size, src_flags),
        };
        let bytes = match bytes {
            Ok(b) => b,
            Err(e) => return Ok(internal_error_response(key, &format!("could not read the copy source: {:?}", e))),
        };
        match range_req {
            Some((start, end)) => bytes.slice(start as usize..=(end as usize).min(bytes.len().saturating_sub(1))),
            None => bytes,
        }
    };
    let part_slice: &[u8] = &part_bytes[..];

    let (hi, lo, hex, raw_md5, write_slice) = if let Some((ref dattr, ref ddek)) = dst_upload_sse {
        let dst_b_id = state.multipart.upload_bucket_id(upload_id).unwrap_or(0);
        let dst_chunk_ctx = crate::sse::SseObjectContext::new(
            dst_b_id,
            key,
            dattr.chunk_aad_version_id(0),
        );
        let part_prefix = match crate::sse::random_bytes::<8>() {
            Ok(p) => p,
            Err(e) => return Ok(internal_error_response(key, &format!("SSE init failed: {}", e))),
        };
        let (ct, _) = match crate::sse::encrypt_full_awe2(ddek, &dst_chunk_ctx, part_prefix, part_num, part_slice) {
            Ok(r) => r,
            Err(e) => return Ok(internal_error_response(key, &format!("SSE encrypt failed: {}", e))),
        };
        let (hi, lo, hex, raw_md5) = if dattr.uses_opaque_etag() {
            let raw_md5 = crate::sse::ssec_part_etag(ddek, part_num, part_slice);
            let (hi, lo) = super::md5_halves(&raw_md5);
            let hex: String = raw_md5.iter().map(|b| format!("{:02x}", b)).collect();
            (hi, lo, hex, raw_md5)
        } else {
            compute_md5(part_slice)
        };
        (hi, lo, hex, raw_md5, Bytes::from(ct))
    } else {
        let (hi, lo, hex, raw_md5) = compute_md5(part_slice);
        (hi, lo, hex, raw_md5, part_bytes.clone())
    };
    let plain_len = part_slice.len() as u64;
    let mp = Arc::clone(&state.multipart);
    let uid_owned = upload_id.to_string();
    let ws = write_slice.clone();
    let staged_path = match tokio::task::spawn_blocking(move || mp.write_staged_part(&uid_owned, part_num, &ws)).await {
        Ok(Ok(p)) => Some(p),
        Ok(Err(e)) => return Ok(internal_error_response(key, &format!("could not store the part: {}", e))),
        Err(e) => return Ok(internal_error_response(key, &format!("part staging task failed: {}", e))),
    };

    match state.multipart.upload_part(
        upload_id,
        part_num,
        0,
        plain_len,
        raw_md5,
        hi,
        lo,
        hex.clone(),
        staged_path,
    ) {
        Ok(_) => {
            let lm = crate::versions::iso8601(state.clock.now_ns());
            let xml = copy_part_result_xml(&hex, &lm);
            let mut resp = with_sse_headers(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/xml")
                    .header(ETAG, format!("\"{}\"", hex)),
                dst_upload_sse.as_ref().map(|(a, _)| a),
            );
            if let Some(v) = copied_vid {
                resp = resp.header("x-amz-copy-source-version-id", v);
            }
            Ok(resp.body(full_body(Bytes::from(xml))).or_500())
        }
        Err(err) => {
            let xml = s3_error_xml(err, "Failed to upload part", key, "req-upc");
            let status = if err == "NoSuchUpload" {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_REQUEST
            };
            Ok(Response::builder()
                .status(status)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

pub async fn list_parts(
    state: Arc<S3ServiceState>,
    bucket: &str,
    key: &str,
    query_map: &HashMap<String, String>,
    iam: Option<&crate::iam::Iam>,
) -> Result<Response<ResponseBody>, hyper::Error> {
    if let Some(et) = query_map.get("encoding-type") {
        if !et.is_empty() && et != "url" {
            return Ok(bad_request(
                "InvalidArgument",
                "Invalid Encoding Method specified in Request",
                key,
            ));
        }
    }
    let url_encode = query_map.get("encoding-type").is_some_and(|s| s == "url");
    let marker: u32 = match query_map.get("part-number-marker") {
        Some(s) if !s.is_empty() => match s.parse::<u32>() {
            Ok(n) => n,
            Err(_) => {
                return Ok(bad_request(
                    "InvalidArgument",
                    "Argument part-number-marker must be a valid integer",
                    key,
                ));
            }
        },
        _ => 0,
    };
    let max_parts: usize = match query_map.get("max-parts") {
        Some(s) => match s.parse::<i32>() {
            Ok(n) if n >= 0 => (n as usize).min(1000),
            _ => {
                return Ok(bad_request(
                    "InvalidArgument",
                    "Argument max-parts must be an integer between 0 and 2147483647",
                    key,
                ));
            }
        },
        None => 1000,
    };

    let upload_id = &query_map["uploadId"];
    match state.multipart.get_upload(upload_id) {
        Some(u) if u.bucket == bucket && u.key == key => {
            let filtered: Vec<_> = u
                .parts
                .values()
                .filter(|p| p.part_number > marker)
                .cloned()
                .collect();
            let is_truncated = max_parts > 0 && filtered.len() > max_parts;
            let page_parts: Vec<_> = filtered.into_iter().take(max_parts).collect();
            let next_marker = if is_truncated {
                page_parts.last().map_or(0, |p| p.part_number)
            } else {
                0
            };
            let enc_key = if url_encode { s3_url_encode(key) } else { key.to_string() };
            let init = crate::acl::owner_for_account(&u.initiator_account, iam);
            let own = crate::acl::owner_for_account(&u.owner_account, iam);
            let xml = list_parts_result_xml(&ListPartsPage {
                bucket,
                key: &enc_key,
                upload_id,
                initiator_id: &init.id,
                initiator_display_name: &init.display_name,
                owner_id: &own.id,
                owner_display_name: &own.display_name,
                part_number_marker: marker,
                next_part_number_marker: next_marker,
                max_parts,
                is_truncated,
                encoding_url: url_encode,
                parts: &page_parts,
            });
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
        _ => {
            let xml = s3_error_xml("NoSuchUpload", "The specified upload does not exist", key, "req-lp");
            Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::parse_copy_source_range;

    #[test]
    fn copy_source_range_requires_strict_ascii_digits_and_order() {
        assert_eq!(parse_copy_source_range("bytes=0-0"), Ok((0, 0)));
        assert_eq!(parse_copy_source_range("bytes=5-4"), Err(()));
        assert_eq!(parse_copy_source_range("bytes=-1"), Err(()));
        assert_eq!(parse_copy_source_range("bytes=+0-5"), Err(()));
        assert_eq!(parse_copy_source_range("bytes=0-+5"), Err(()));
        assert_eq!(parse_copy_source_range("bytes=0-18446744073709551616"), Err(()));
    }
}
