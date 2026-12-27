//! Shared oracle checks for Issue #271 fuzz targets (`checksum_headers`,
//! `list_buckets_query`, `raw_s3_key`), called by both `fuzz_targets/*.rs` and unit tests.

use http_body_util::BodyExt;
use hyper::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use hyper::{Method, StatusCode};
use s3_server::bucket_config::{
    base64_decode as bucket_base64_decode, base64_encode as bucket_base64_encode,
};
use s3_server::checksum::{base64_decode, requested_checksum, ChecksumAlgorithm};
use s3_server::manifest::{Live, Manifest, ReplayFrom, MAX_LIVE_SEGMENTS};
use s3_server::meta_index::ObjectMeta;
use s3_server::ops::bucket::{decode_hex_token, encode_hex_token, parse_list_objects_query};
use s3_server::ops::multipart::parse_copy_source_range;
use s3_server::ops::object::{parse_object_attributes_headers, ObjectAttributesQuery};
use s3_server::ops::service::list_buckets;
use s3_server::ops::{classify, parse_copy_source, ClassifyRefusal, Operation, OPS};
use s3_server::precondition::{
    etag_matches, format_http_date, parse_http_date, parse_http_date_or_iso, precondition,
    ObjectFacts, PreconditionOutcome,
};
use s3_server::segment::{decode_row, encode_segment, parse_block, sort_key, Entry, SegEntry, BLOCK};
use s3_server::segment_set::MAX_LEVEL;
use s3_server::{
    base64_encode, parse_s3_target, percent_decode, percent_decode_path_bytes, raw_s3_key,
    ParsedTarget, S3ServiceState,
};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

fn hex_decode_strict(t: &str) -> Option<Vec<u8>> {
    if t.len() % 2 != 0 || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..t.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&t[i..i + 2], 16).ok())
        .collect()
}

fn check_single_checksum_header(header_name: &'static str, expected_alg: ChecksumAlgorithm, val: &[u8]) {
    let Ok(hv) = HeaderValue::from_bytes(val) else {
        return;
    };
    let mut headers = HeaderMap::new();
    headers.insert(header_name, hv);
    if let Ok(Some((alg, Some(decoded_str)))) = requested_checksum(&headers) {
        assert_eq!(alg, expected_alg);
        let decoded = base64_decode(&decoded_str).expect("requested_checksum accepted invalid base64");
        let expected_len = match alg {
            ChecksumAlgorithm::Crc32 | ChecksumAlgorithm::Crc32c => 4,
            ChecksumAlgorithm::Crc64Nvme => 8,
            ChecksumAlgorithm::Sha1 => 20,
            ChecksumAlgorithm::Sha256 => 32,
        };
        assert_eq!(decoded.len(), expected_len);
        assert_eq!(
            base64_encode(&decoded),
            decoded_str,
            "checksum header {:?} decoded and re-encoded does not match input {:?}",
            header_name,
            decoded_str
        );
    }
}

/// Oracle for `checksum_headers`:
/// - `requested_checksum`, `checksum::base64_decode`, and `bucket_config::base64_decode` never panic on arbitrary bytes.
/// - Decoding valid base64 through either decoder and encoding it again gives the input.
/// - Valid 8-byte (CRC64NVME), 16-byte (Content-MD5), and 32-byte (SHA256) base64 digests round-trip.
pub fn check_checksum_headers(data: &[u8]) {
    if let Ok(s) = std::str::from_utf8(data) {
        if let Some(raw) = base64_decode(s) {
            assert_eq!(
                base64_encode(&raw),
                s,
                "checksum::base64_decode accepted non-canonical input {:?}",
                s
            );
        }
        if let Ok(raw) = bucket_base64_decode(s) {
            assert_eq!(
                base64_encode(&raw),
                s,
                "bucket_config::base64_decode accepted non-canonical input {:?}",
                s
            );
            assert_eq!(
                bucket_base64_encode(&raw),
                s,
                "bucket_config::base64_encode round-trip mismatch for {:?}",
                s
            );
        }
    }

    check_single_checksum_header("x-amz-checksum-crc64nvme", ChecksumAlgorithm::Crc64Nvme, data);
    check_single_checksum_header("x-amz-checksum-sha256", ChecksumAlgorithm::Sha256, data);

    // Combined header fuzzing (newline-separated crc64nvme, sha256, sdk-algorithm, trailer).
    let text = String::from_utf8_lossy(data);
    let mut lines = text.split('\n');
    let mut combined = HeaderMap::new();
    for name in [
        "x-amz-checksum-crc64nvme",
        "x-amz-checksum-sha256",
        "x-amz-sdk-checksum-algorithm",
        "x-amz-trailer",
    ] {
        if let Some(line) = lines.next() {
            if !line.is_empty() {
                if let Ok(hv) = HeaderValue::from_str(line) {
                    combined.insert(name, hv);
                }
            }
        }
    }
    if let Ok(Some((_alg, Some(val)))) = requested_checksum(&combined) {
        let decoded = base64_decode(&val).expect("requested_checksum accepted invalid base64");
        assert_eq!(
            base64_encode(&decoded),
            val,
            "combined checksum header value {:?} did not round-trip",
            val
        );
    }

    // Valid digest round-trip for CRC64NVME (8 bytes) and SHA256 (32 bytes).
    let mut d8 = [0u8; 8];
    for (i, &b) in data.iter().take(8).enumerate() {
        d8[i] = b;
    }
    let b64_8 = base64_encode(&d8);
    let mut h8 = HeaderMap::new();
    h8.insert("x-amz-checksum-crc64nvme", HeaderValue::from_str(&b64_8).unwrap());
    h8.insert("x-amz-sdk-checksum-algorithm", HeaderValue::from_static("CRC64NVME"));
    assert_eq!(
        requested_checksum(&h8),
        Ok(Some((ChecksumAlgorithm::Crc64Nvme, Some(b64_8.clone()))))
    );
    assert_eq!(base64_decode(&b64_8).as_deref(), Some(&d8[..]));

    let mut d32 = [0u8; 32];
    if !data.is_empty() {
        for (i, slot) in d32.iter_mut().enumerate() {
            *slot = data[i % data.len()];
        }
    }
    let b64_32 = base64_encode(&d32);
    let mut h32 = HeaderMap::new();
    h32.insert("x-amz-checksum-sha256", HeaderValue::from_str(&b64_32).unwrap());
    h32.insert("x-amz-sdk-checksum-algorithm", HeaderValue::from_static("SHA256"));
    assert_eq!(
        requested_checksum(&h32),
        Ok(Some((ChecksumAlgorithm::Sha256, Some(b64_32.clone()))))
    );
    assert_eq!(base64_decode(&b64_32).as_deref(), Some(&d32[..]));

    let mut d16 = [0u8; 16];
    if !data.is_empty() {
        for (i, slot) in d16.iter_mut().enumerate() {
            *slot = data[i % data.len()];
        }
    }
    let b64_16 = base64_encode(&d16);
    assert_eq!(bucket_base64_encode(&d16), b64_16);
    assert_eq!(bucket_base64_decode(&b64_16).as_deref(), Ok(&d16[..]));
}

fn list_buckets_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("create tokio runtime")
    })
}

fn list_buckets_state() -> &'static Arc<S3ServiceState> {
    static STATE: OnceLock<Arc<S3ServiceState>> = OnceLock::new();
    STATE.get_or_init(|| {
        let state = Arc::new(S3ServiceState::new());
        {
            let mut engine = state.engine.write();
            for name in ["bkt-a", "bkt-b", "other-c"] {
                engine.create_bucket(name).expect("create seed bucket");
            }
        }
        state
    })
}

fn call_list_buckets(query_map: &HashMap<String, String>) -> (StatusCode, String) {
    let rt = list_buckets_runtime();
    let state = Arc::clone(list_buckets_state());
    rt.block_on(async move {
        let resp = list_buckets(state, query_map, None, false, None)
            .await
            .expect("list_buckets never returns hyper::Error");
        let status = resp.status();
        let collected = resp.into_body().collect().await.expect("collect body");
        let xml = String::from_utf8_lossy(&collected.to_bytes()).into_owned();
        (status, xml)
    })
}

fn extract_tag<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    xml.split(&open)
        .skip(1)
        .filter_map(|p| p.split(&close).next())
        .collect()
}

fn assert_list_buckets_query_map(query_map: &HashMap<String, String>) {
    let (status, xml) = call_list_buckets(query_map);
    let (status2, xml2) = call_list_buckets(query_map);
    assert_eq!(status, status2, "non-deterministic status for {:?}", query_map);
    assert_eq!(xml, xml2, "non-deterministic body for {:?}", query_map);

    if let Some(mb) = query_map.get("max-buckets") {
        let valid_mb = mb
            .parse::<i64>()
            .ok()
            .filter(|&n| (1..=10_000).contains(&n));
        if valid_mb.is_none() {
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "max-buckets={:?} outside 1..=10000 must return 400 error, never clamp (got {} with body:\n{})",
                mb,
                status,
                xml
            );
            assert!(
                xml.contains("<Code>InvalidArgument</Code>"),
                "expected InvalidArgument for max-buckets={:?}, got:\n{}",
                mb,
                xml
            );
            return;
        }
    }

    if let Some(tok) = query_map.get("continuation-token") {
        let valid_tok = hex_decode_strict(tok).and_then(|b| String::from_utf8(b).ok()).is_some();
        if !valid_tok {
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "invalid continuation-token={:?} must return 400 InvalidArgument (got {} with body:\n{})",
                tok,
                status,
                xml
            );
            assert!(xml.contains("<Code>InvalidArgument</Code>"));
            return;
        }
    }

    assert_eq!(status, StatusCode::OK, "valid query {:?} failed: {}", query_map, xml);
    if let Some(mb) = query_map.get("max-buckets") {
        let limit = mb.parse::<usize>().unwrap();
        let names = extract_tag(&xml, "Name");
        assert!(names.len() <= limit, "returned {} > max-buckets={}", names.len(), limit);
    }

    // If truncated, following the returned ContinuationToken must succeed deterministically.
    if let Some(&next_tok) = extract_tag(&xml, "ContinuationToken").first() {
        let mut next_q = query_map.clone();
        next_q.insert("continuation-token".to_string(), next_tok.to_string());
        let (next_status, next_xml) = call_list_buckets(&next_q);
        assert_eq!(
            next_status,
            StatusCode::OK,
            "returned continuation token {:?} was rejected: {}",
            next_tok,
            next_xml
        );
        let prev_names = extract_tag(&xml, "Name");
        let next_names = extract_tag(&next_xml, "Name");
        if let (Some(&last_prev), Some(&first_next)) = (prev_names.last(), next_names.first()) {
            assert!(
                last_prev < first_next,
                "pagination order broken: {:?} before {:?}",
                last_prev,
                first_next
            );
        }
    }
}

/// Oracle for `list_buckets_query`:
/// - `list_buckets` never panics on arbitrary `max-buckets`, `continuation-token`, `prefix`.
/// - `max-buckets` outside `1..=10000` is always a 400 `InvalidArgument` error, never clamped.
/// - Valid `continuation-token` values parse and page deterministically.
pub fn check_list_buckets_query(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let mut query_map = HashMap::new();
    for pair in text.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            let dec_k = percent_decode(k);
            let dec_v = percent_decode(v);
            query_map.insert(dec_k.to_lowercase(), dec_v.clone());
            query_map.insert(dec_k, dec_v);
        }
    }
    assert_list_buckets_query_map(&query_map);

    if !text.contains('=') {
        let mut mb_only = HashMap::new();
        mb_only.insert("max-buckets".to_string(), text.as_ref().to_string());
        assert_list_buckets_query_map(&mb_only);

        let mut tok_only = HashMap::new();
        tok_only.insert("continuation-token".to_string(), text.as_ref().to_string());
        assert_list_buckets_query_map(&tok_only);
    }
}

fn percent_encode_bytes(bytes: &[u8], keep_slash: bool) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        let unreserved = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (keep_slash && b == b'/');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

/// Oracle for `raw_s3_key`:
/// - `raw_s3_key` and `percent_decode_path_bytes` never panic on arbitrary bytes or invalid UTF-8 / `%`.
/// - Percent-encoding arbitrary bytes and calling `percent_decode_path_bytes` (directly and via `raw_s3_key`)
///   returns the exact original bytes.
pub fn check_raw_s3_key(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let direct = percent_decode_path_bytes(&text);
    assert!(direct.len() <= text.len());

    let mut parts = text.splitn(2, '\n');
    let uri_path = parts.next().unwrap_or("");
    let host_header = parts.next();

    let raw = raw_s3_key(uri_path, host_header);
    if let Some(raw_key) = raw {
        let decoded = percent_decode_path_bytes(raw_key);
        assert!(decoded.len() <= raw_key.len());
        match parse_s3_target(uri_path, host_header) {
            ParsedTarget::Object { key, .. } => {
                assert_eq!(String::from_utf8_lossy(&decoded).as_ref(), key.as_str());
            }
            other => panic!("raw_s3_key returned Some({:?}) but parse_s3_target returned {:?}", raw_key, other),
        }
    } else {
        assert!(!matches!(parse_s3_target(uri_path, host_header), ParsedTarget::Object { .. }));
    }

    // Round-trip arbitrary raw bytes through percent encoding + percent_decode_path_bytes + raw_s3_key.
    let encoded_all = percent_encode_bytes(data, false);
    assert_eq!(percent_decode_path_bytes(&encoded_all), data);

    // An empty key leaves `/mybucket/`: a single trailing slash names the bucket, not an object
    // with an empty key (#260, PR #284), so no key comes back.
    if data.is_empty() {
        assert_eq!(raw_s3_key("/mybucket/", None), None);
        assert_eq!(raw_s3_key("/mybucket/?partNumber=1&ignored=%20", None), None);
        assert!(matches!(parse_s3_target("/mybucket/", None), ParsedTarget::Bucket { .. }));
    } else {
        let path_uri = format!("/mybucket/{}", encoded_all);
        let extracted = raw_s3_key(&path_uri, None).expect("path-style URI must yield raw_s3_key");
        assert_eq!(percent_decode_path_bytes(extracted), data);

        let path_uri_with_query = format!("/mybucket/{}?partNumber=1&ignored=%20", encoded_all);
        let extracted_q = raw_s3_key(&path_uri_with_query, None).expect("query-bearing path must yield raw_s3_key");
        assert_eq!(percent_decode_path_bytes(extracted_q), data);

        let encoded_with_slash = percent_encode_bytes(data, true);
        let path_slash_uri = format!("/mybucket/{}", encoded_with_slash);
        let extracted_slash = raw_s3_key(&path_slash_uri, None).expect("path-style URI with literal slashes must yield raw_s3_key");
        assert_eq!(percent_decode_path_bytes(extracted_slash), data);
    }

    if !data.is_empty() {
        let vhost_uri = format!("/{}", encoded_all);
        let extracted_vh = raw_s3_key(&vhost_uri, Some("mybucket.s3.amazonaws.com"))
            .expect("vhost URI must yield raw_s3_key");
        assert_eq!(percent_decode_path_bytes(extracted_vh), data);
    }
}

fn canonical_operation_cases() -> &'static [(
    Operation,
    Method,
    Option<&'static str>,
    Option<&'static str>,
    &'static str,
    Option<&'static str>,
)] {
    &[
        (Operation::ListBuckets, Method::GET, None, None, "", None),
        (Operation::CreateBucket, Method::PUT, Some("bkt"), None, "", None),
        (Operation::DeleteBucket, Method::DELETE, Some("bkt"), None, "", None),
        (Operation::HeadBucket, Method::HEAD, Some("bkt"), None, "", None),
        (Operation::ListObjects, Method::GET, Some("bkt"), None, "", None),
        (Operation::ListObjectsV2, Method::GET, Some("bkt"), None, "list-type=2", None),
        (Operation::ListObjectVersions, Method::GET, Some("bkt"), None, "versions", None),
        (Operation::GetBucketLocation, Method::GET, Some("bkt"), None, "location", None),
        (Operation::GetBucketVersioning, Method::GET, Some("bkt"), None, "versioning", None),
        (Operation::PutBucketVersioning, Method::PUT, Some("bkt"), None, "versioning", None),
        (Operation::GetBucketLifecycle, Method::GET, Some("bkt"), None, "lifecycle", None),
        (Operation::PutBucketLifecycle, Method::PUT, Some("bkt"), None, "lifecycle", None),
        (Operation::DeleteBucketLifecycle, Method::DELETE, Some("bkt"), None, "lifecycle", None),
        (Operation::GetBucketCors, Method::GET, Some("bkt"), None, "cors", None),
        (Operation::PutBucketCors, Method::PUT, Some("bkt"), None, "cors", None),
        (Operation::DeleteBucketCors, Method::DELETE, Some("bkt"), None, "cors", None),
        (Operation::GetBucketTagging, Method::GET, Some("bkt"), None, "tagging", None),
        (Operation::PutBucketTagging, Method::PUT, Some("bkt"), None, "tagging", None),
        (Operation::GetBucketLogging, Method::GET, Some("bkt"), None, "logging", None),
        (Operation::PutBucketLogging, Method::PUT, Some("bkt"), None, "logging", None),
        (Operation::DeleteBucketTagging, Method::DELETE, Some("bkt"), None, "tagging", None),
        (Operation::CorsPreflight, Method::OPTIONS, Some("bkt"), None, "", None),
        (Operation::ListMultipartUploads, Method::GET, Some("bkt"), None, "uploads", None),
        (Operation::DeleteObjects, Method::POST, Some("bkt"), None, "delete", None),
        (Operation::PutObject, Method::PUT, Some("bkt"), Some("obj"), "", None),
        (Operation::PostObject, Method::POST, Some("bkt"), None, "", None),
        (Operation::CopyObject, Method::PUT, Some("bkt"), Some("obj"), "", Some("/src/key")),
        (Operation::GetObject, Method::GET, Some("bkt"), Some("obj"), "", None),
        (Operation::GetObjectAttributes, Method::GET, Some("bkt"), Some("obj"), "attributes", None),
        (Operation::HeadObject, Method::HEAD, Some("bkt"), Some("obj"), "", None),
        (Operation::DeleteObject, Method::DELETE, Some("bkt"), Some("obj"), "", None),
        (Operation::CreateMultipartUpload, Method::POST, Some("bkt"), Some("obj"), "uploads", None),
        (Operation::UploadPart, Method::PUT, Some("bkt"), Some("obj"), "partNumber=1&uploadId=u1", None),
        (Operation::UploadPartCopy, Method::PUT, Some("bkt"), Some("obj"), "partNumber=1&uploadId=u1", Some("/src/key")),
        (Operation::CompleteMultipartUpload, Method::POST, Some("bkt"), Some("obj"), "uploadId=u1", None),
        (Operation::AbortMultipartUpload, Method::DELETE, Some("bkt"), Some("obj"), "uploadId=u1", None),
        (Operation::ListParts, Method::GET, Some("bkt"), Some("obj"), "uploadId=u1", None),
        (Operation::GetObjectTagging, Method::GET, Some("bkt"), Some("obj"), "tagging", None),
        (Operation::PutObjectTagging, Method::PUT, Some("bkt"), Some("obj"), "tagging", None),
        (Operation::DeleteObjectTagging, Method::DELETE, Some("bkt"), Some("obj"), "tagging", None),
        (Operation::GetObjectLockConfiguration, Method::GET, Some("bkt"), None, "object-lock", None),
        (Operation::PutObjectLockConfiguration, Method::PUT, Some("bkt"), None, "object-lock", None),
        (Operation::GetObjectRetention, Method::GET, Some("bkt"), Some("obj"), "retention", None),
        (Operation::PutObjectRetention, Method::PUT, Some("bkt"), Some("obj"), "retention", None),
        (Operation::GetObjectLegalHold, Method::GET, Some("bkt"), Some("obj"), "legal-hold", None),
        (Operation::PutObjectLegalHold, Method::PUT, Some("bkt"), Some("obj"), "legal-hold", None),
        (Operation::GetBucketPolicy, Method::GET, Some("bkt"), None, "policy", None),
        (Operation::PutBucketPolicy, Method::PUT, Some("bkt"), None, "policy", None),
        (Operation::DeleteBucketPolicy, Method::DELETE, Some("bkt"), None, "policy", None),
        (Operation::GetBucketPolicyStatus, Method::GET, Some("bkt"), None, "policyStatus", None),
        (Operation::GetBucketAcl, Method::GET, Some("bkt"), None, "acl", None),
        (Operation::PutBucketAcl, Method::PUT, Some("bkt"), None, "acl", None),
        (Operation::GetObjectAcl, Method::GET, Some("bkt"), Some("obj"), "acl", None),
        (Operation::PutObjectAcl, Method::PUT, Some("bkt"), Some("obj"), "acl", None),
        (Operation::GetBucketOwnershipControls, Method::GET, Some("bkt"), None, "ownershipControls", None),
        (Operation::PutBucketOwnershipControls, Method::PUT, Some("bkt"), None, "ownershipControls", None),
        (Operation::DeleteBucketOwnershipControls, Method::DELETE, Some("bkt"), None, "ownershipControls", None),
        (Operation::GetPublicAccessBlock, Method::GET, Some("bkt"), None, "publicAccessBlock", None),
        (Operation::PutPublicAccessBlock, Method::PUT, Some("bkt"), None, "publicAccessBlock", None),
        (Operation::DeletePublicAccessBlock, Method::DELETE, Some("bkt"), None, "publicAccessBlock", None),
        (Operation::GetBucketEncryption, Method::GET, Some("bkt"), None, "encryption", None),
        (Operation::PutBucketEncryption, Method::PUT, Some("bkt"), None, "encryption", None),
        (Operation::DeleteBucketEncryption, Method::DELETE, Some("bkt"), None, "encryption", None),
        (Operation::GetBucketDurability, Method::GET, Some("bkt"), None, "durability", None),
        (Operation::PutBucketDurability, Method::PUT, Some("bkt"), None, "durability", None),
        (Operation::DeleteBucketDurability, Method::DELETE, Some("bkt"), None, "durability", None),
        (Operation::GetBucketWebsite, Method::GET, Some("bkt"), None, "website", None),
        (Operation::PutBucketWebsite, Method::PUT, Some("bkt"), None, "website", None),
        (Operation::DeleteBucketWebsite, Method::DELETE, Some("bkt"), None, "website", None),
    ]
}

fn reorder_query(query: &str, sort_pairs: bool) -> String {
    let mut parts: Vec<&str> = query.split('&').filter(|p| !p.is_empty()).collect();
    if sort_pairs {
        parts.sort_unstable();
    } else {
        parts.reverse();
    }
    parts.join("&")
}

fn check_classify_one(method: &Method, bucket: Option<&str>, key: Option<&str>, query: &str, hdrs: &HeaderMap) {
    let r1 = classify(method, bucket, key, query, hdrs);
    let rev_q = reorder_query(query, false);
    let sort_q = reorder_query(query, true);
    let r2 = classify(method, bucket, key, &rev_q, hdrs);
    let r3 = classify(method, bucket, key, &sort_q, hdrs);
    assert_eq!(
        r1, r2,
        "classify depended on query parameter order for {} {:?}/{:?} ?{:?} vs ?{:?}",
        method, bucket, key, query, rev_q
    );
    assert_eq!(
        r1, r3,
        "classify depended on query parameter sort order for {} {:?}/{:?} ?{:?} vs ?{:?}",
        method, bucket, key, query, sort_q
    );
}

/// Oracle for `classify` (#148, #448):
/// - Every input yields an `Operation` or `ClassifyRefusal` without panicking.
/// - Reordering/sorting query parameters produces the identical classification.
/// - Every `Operation` in `OPS` round-trips from its canonical request.
pub fn check_classify(data: &[u8]) {
    static CANONICAL_OK: OnceLock<()> = OnceLock::new();
    CANONICAL_OK.get_or_init(|| {
        let mut seen = Vec::new();
        for (expected, method, bucket, key, query, copy) in canonical_operation_cases() {
            let mut hdrs = HeaderMap::new();
            if let Some(c) = copy {
                hdrs.insert("x-amz-copy-source", HeaderValue::from_static(c));
            }
            if *expected == Operation::PostObject {
                hdrs.insert(CONTENT_TYPE, HeaderValue::from_static("multipart/form-data; boundary=x"));
            }
            let got = classify(method, *bucket, *key, query, &hdrs)
                .unwrap_or_else(|e| panic!("canonical {:?} refused: {:?}", expected, e));
            assert_eq!(got, *expected, "canonical mismatch for {:?}", expected);
            check_classify_one(method, *bucket, *key, query, &hdrs);
            if !seen.contains(&got) {
                seen.push(got);
            }
        }
        assert_eq!(seen.len(), OPS.len(), "every Operation variant in OPS must be covered");
    });

    let text = String::from_utf8_lossy(data);
    // Support structured multi-field seeds (`METHOD\nbucket\nkey\nheaders\nquery`) AND raw query strings.
    let raw_query = if let Some(rest) = text.strip_prefix("REQ:") {
        let mut lines = rest.splitn(5, '\n');
        let m_str = lines.next().unwrap_or("GET");
        let b_str = lines.next().unwrap_or("");
        let k_str = lines.next().unwrap_or("");
        let h_flags = lines.next().unwrap_or("");
        let q = lines.next().unwrap_or("");
        let method = Method::from_bytes(m_str.as_bytes()).unwrap_or(Method::GET);
        let bucket = (!b_str.is_empty()).then_some(b_str);
        let key = (!k_str.is_empty()).then_some(k_str);
        let mut hdrs = HeaderMap::new();
        if h_flags.contains('C') {
            hdrs.insert("x-amz-copy-source", HeaderValue::from_static("/src/key"));
        }
        if h_flags.contains('F') {
            hdrs.insert(CONTENT_TYPE, HeaderValue::from_static("multipart/form-data; boundary=x"));
        }
        check_classify_one(&method, bucket, key, q, &hdrs);
        q
    } else {
        text.as_ref()
    };

    let methods = [Method::GET, Method::PUT, Method::POST, Method::DELETE, Method::HEAD, Method::OPTIONS];
    let selector = data.first().copied().unwrap_or(0) as usize;
    let bucket_opts = [None, Some("bkt"), Some("")];
    let key_opts = [None, Some("obj"), Some("")];
    let b = bucket_opts[(selector >> 3) % bucket_opts.len()];
    let k = key_opts[(selector >> 5) % key_opts.len()];
    let mut hdrs = HeaderMap::new();
    if selector & 0x40 != 0 {
        hdrs.insert("x-amz-copy-source", HeaderValue::from_static("/src/k"));
    }
    if selector & 0x80 != 0 {
        hdrs.insert(CONTENT_TYPE, HeaderValue::from_static("multipart/form-data; boundary=x"));
    }
    for m in &methods {
        check_classify_one(m, b, k, raw_query, &hdrs);
    }
    // Also exercise explicit arbitrary-order queries with PUT object + headers so sub-resource order bugs fail fast.
    let mut empty_hdrs = HeaderMap::new();
    check_classify_one(&Method::PUT, Some("bkt"), Some("obj"), raw_query, &empty_hdrs);
    empty_hdrs.insert("x-amz-copy-source", HeaderValue::from_static("/src/k"));
    check_classify_one(&Method::PUT, Some("bkt"), Some("obj"), raw_query, &empty_hdrs);
    let _: Result<Operation, ClassifyRefusal> = classify(&Method::GET, Some("bkt"), None, raw_query, &HeaderMap::new());
}

fn assert_list_objects_oracle(query_map: &HashMap<String, String>, v2: bool) {
    let res = parse_list_objects_query(query_map, v2);
    assert_eq!(res, parse_list_objects_query(query_map, v2));

    let bad_enc = query_map
        .get("encoding-type")
        .is_some_and(|et| !et.is_empty() && et != "url");
    if bad_enc {
        assert!(
            matches!(res, Err(("InvalidArgument", _))),
            "encoding-type={:?} must return InvalidArgument, got {:?}",
            query_map.get("encoding-type"),
            res
        );
        return;
    }

    let bad_max_keys = query_map
        .get("max-keys")
        .is_some_and(|s| s.parse::<i32>().ok().filter(|&n| n >= 0).is_none());
    if bad_max_keys {
        assert!(
            matches!(res, Err(("InvalidArgument", _))),
            "max-keys={:?} must return InvalidArgument, got {:?}",
            query_map.get("max-keys"),
            res
        );
        return;
    }

    let bad_tok = v2
        && query_map
            .get("continuation-token")
            .is_some_and(|t| decode_hex_token(t).is_none());
    if bad_tok {
        assert!(
            matches!(res, Err(("InvalidArgument", _))),
            "continuation-token={:?} must return InvalidArgument, got {:?}",
            query_map.get("continuation-token"),
            res
        );
        return;
    }

    let parsed = res.unwrap_or_else(|e| panic!("valid ListObjects query {:?} failed: {:?}", query_map, e));
    assert!(parsed.max_keys <= 1000);
    if let Some(mk) = query_map.get("max-keys") {
        let want = (mk.parse::<i32>().unwrap() as usize).min(1000);
        assert_eq!(parsed.max_keys, want);
    } else {
        assert_eq!(parsed.max_keys, 1000);
    }
    assert_eq!(
        parsed.url_encode,
        query_map.get("encoding-type").is_some_and(|et| et == "url")
    );
    assert_eq!(
        parsed.fetch_owner,
        v2 && query_map
            .get("fetch-owner")
            .is_some_and(|f| f.eq_ignore_ascii_case("true"))
    );
    assert_eq!(parsed.prefix, query_map.get("prefix").map(String::as_str).unwrap_or(""));
    assert_eq!(parsed.delimiter, query_map.get("delimiter").map(String::as_str).unwrap_or(""));
    if v2 {
        if let Some(t) = query_map.get("continuation-token") {
            assert_eq!(parsed.start, decode_hex_token(t).unwrap());
        } else {
            assert_eq!(
                parsed.start,
                query_map.get("start-after").map(String::as_bytes).unwrap_or(&[])
            );
        }
    } else {
        assert_eq!(
            parsed.start,
            query_map.get("marker").map(String::as_bytes).unwrap_or(&[])
        );
    }
}

/// Oracle for `list_objects_query` (#114, #444):
/// - `parse_list_objects_query` never panics for v1 or v2.
/// - Every invalid `encoding-type`, `max-keys`, or v2 `continuation-token` returns `InvalidArgument`.
/// - Server-issued hex tokens (`encode_hex_token`) always round-trip back to original bytes.
pub fn check_list_objects_query(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    let mut query_map = HashMap::new();
    for pair in text.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            query_map.insert(percent_decode(k), percent_decode(v));
        }
    }
    for v2 in [false, true] {
        assert_list_objects_oracle(&query_map, v2);
    }

    if !text.contains('=') {
        for key in ["max-keys", "continuation-token", "encoding-type", "prefix", "delimiter"] {
            let mut single = HashMap::new();
            single.insert(key.to_string(), text.as_ref().to_string());
            assert_list_objects_oracle(&single, false);
            assert_list_objects_oracle(&single, true);
        }
    }

    // Any token encoded by the server must decode back identically under v2.
    let mut tok_map = HashMap::new();
    tok_map.insert("continuation-token".to_string(), encode_hex_token(data));
    let parsed = parse_list_objects_query(&tok_map, true).expect("server token must parse back");
    assert_eq!(parsed.start.as_slice(), data);
}

fn expected_object_attributes(
    headers: &HeaderMap,
) -> Result<ObjectAttributesQuery, &'static str> {
    let mut out = ObjectAttributesQuery {
        want_etag: false,
        want_checksum: false,
        want_parts: false,
        want_storage_class: false,
        want_size: false,
        max_parts: 1000,
        part_marker: 0,
    };
    let mut any_attr = false;
    for val in headers.get_all("x-amz-object-attributes") {
        let Ok(raw) = val.to_str() else {
            return Err("InvalidArgument");
        };
        for tok in raw.split(',').map(|t| t.trim()).filter(|t| !t.is_empty()) {
            any_attr = true;
            match tok {
                "ETag" => out.want_etag = true,
                "Checksum" => out.want_checksum = true,
                "ObjectParts" => out.want_parts = true,
                "StorageClass" => out.want_storage_class = true,
                "ObjectSize" => out.want_size = true,
                _ => return Err("InvalidArgument"),
            }
        }
    }
    if !any_attr {
        return Err("InvalidArgument");
    }
    if let Some(s) = headers.get("x-amz-max-parts").and_then(|v| v.to_str().ok()) {
        match s.trim().parse::<usize>() {
            Ok(n) if n > 0 => out.max_parts = n.min(1000),
            _ => return Err("InvalidArgument"),
        }
    }
    if let Some(s) = headers
        .get("x-amz-part-number-marker")
        .and_then(|v| v.to_str().ok())
    {
        match s.trim().parse::<usize>() {
            Ok(n) => out.part_marker = n,
            Err(_) => return Err("InvalidArgument"),
        }
    }
    Ok(out)
}

fn assert_object_attributes_oracle(headers: &HeaderMap) {
    let got = parse_object_attributes_headers(headers);
    let want = expected_object_attributes(headers);
    match want {
        Ok(expected) => assert_eq!(
            got,
            Ok(expected),
            "parse_object_attributes_headers mismatch for {:?}",
            headers
        ),
        Err(code) => assert!(
            matches!(got, Err((c, _)) if c == code),
            "expected Err(({:?}, _)) for {:?}, got {:?}",
            code,
            headers,
            got
        ),
    }
}

/// Oracle for `object_attributes_header` (#117, #447):
/// - Case-sensitive trimmed matching of `ETag`, `Checksum`, `ObjectParts`, `StorageClass`, `ObjectSize`.
/// - Unknown/empty attributes and invalid `x-amz-max-parts` / `x-amz-part-number-marker` return `InvalidArgument`.
/// - Splitting attributes across multiple `x-amz-object-attributes` header lines gives the same result as one comma-joined header.
pub fn check_object_attributes_header(data: &[u8]) {
    if let Ok(hv) = HeaderValue::from_bytes(data) {
        let mut raw_attr = HeaderMap::new();
        raw_attr.insert("x-amz-object-attributes", hv.clone());
        assert_object_attributes_oracle(&raw_attr);

        let mut raw_max = HeaderMap::new();
        raw_max.insert("x-amz-object-attributes", HeaderValue::from_static("ObjectParts"));
        raw_max.insert("x-amz-max-parts", hv);
        assert_object_attributes_oracle(&raw_max);
    }

    let text = String::from_utf8_lossy(data);
    let mut headers = HeaderMap::new();
    let mut combined_attr_vals: Vec<String> = Vec::new();
    let mut split_tokens: Vec<String> = Vec::new();
    let mut opt_max_parts: Option<HeaderValue> = None;
    let mut opt_part_marker: Option<HeaderValue> = None;

    for line in text.split('\n') {
        if let Some(v) = line.strip_prefix("x-amz-max-parts:") {
            if let Ok(hv) = HeaderValue::from_str(v) {
                headers.insert("x-amz-max-parts", hv.clone());
                opt_max_parts = Some(hv);
            }
        } else if let Some(v) = line.strip_prefix("x-amz-part-number-marker:") {
            if let Ok(hv) = HeaderValue::from_str(v) {
                headers.insert("x-amz-part-number-marker", hv.clone());
                opt_part_marker = Some(hv);
            }
        } else if let Ok(hv) = HeaderValue::from_str(line) {
            headers.append("x-amz-object-attributes", hv);
            combined_attr_vals.push(line.to_string());
            for tok in line.split(',') {
                split_tokens.push(tok.to_string());
            }
        }
    }

    assert_object_attributes_oracle(&headers);

    if !combined_attr_vals.is_empty() {
        let mut single = HeaderMap::new();
        if let Ok(hv) = HeaderValue::from_str(&combined_attr_vals.join(",")) {
            single.insert("x-amz-object-attributes", hv);
            if let Some(ref mp) = opt_max_parts {
                single.insert("x-amz-max-parts", mp.clone());
            }
            if let Some(ref pm) = opt_part_marker {
                single.insert("x-amz-part-number-marker", pm.clone());
            }
            assert_object_attributes_oracle(&single);

            let mut split = HeaderMap::new();
            for tok in &split_tokens {
                if let Ok(hv) = HeaderValue::from_str(tok) {
                    split.append("x-amz-object-attributes", hv);
                }
            }
            if let Some(ref mp) = opt_max_parts {
                split.insert("x-amz-max-parts", mp.clone());
            }
            if let Some(ref pm) = opt_part_marker {
                split.insert("x-amz-part-number-marker", pm.clone());
            }
            assert_object_attributes_oracle(&split);
            match (
                parse_object_attributes_headers(&single),
                parse_object_attributes_headers(&split),
            ) {
                (Ok(a), Ok(b)) => assert_eq!(
                    a, b,
                    "multi-header split disagreed with single comma header for {:?}",
                    combined_attr_vals
                ),
                (Err((ca, _)), Err((cb, _))) => assert_eq!(ca, cb),
                (a, b) => panic!("multi-header equivalence mismatch: {:?} vs {:?}", a, b),
            }
        }
    }

    // Absent x-amz-object-attributes header must always return InvalidArgument.
    let empty_hdrs = HeaderMap::new();
    assert!(matches!(
        parse_object_attributes_headers(&empty_hdrs),
        Err(("InvalidArgument", _))
    ));
}

fn crc32c_sw(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
        }
    }
    !crc
}

fn assert_parse_block_contract(block: &[u8]) {
    assert_eq!(block.len(), BLOCK);
    let expected_crc = crc32c_sw(&block[..BLOCK - 4]);
    let stored_crc = u32::from_le_bytes(block[BLOCK - 4..BLOCK].try_into().unwrap());
    let crc_ok = expected_crc == stored_crc;
    let count = u16::from_le_bytes([block[0], block[1]]);
    let res = parse_block(block, 0);
    if !crc_ok {
        assert!(res.is_err(), "parse_block must reject bad CRC");
    } else if count == 0 {
        assert!(res.is_err(), "parse_block must reject empty block (count=0)");
    } else if let Ok(entries) = res {
        assert!(!entries.is_empty());
        assert_eq!(entries.len(), count as usize);
    }
}

/// Oracle for `meta_segment` (#26, #449):
/// - `parse_block`, `decode_row`, and `Manifest::decode` never panic on arbitrary bytes.
/// - Bad CRC or empty block is rejected by `parse_block`; damaged manifests return `None`.
/// - Segments and manifests written by `encode_segment` and `Manifest::encode` round-trip identically.
pub fn check_meta_segment(data: &[u8]) {
    if let Some(m) = Manifest::decode(data) {
        assert!(m.segments.len() <= MAX_LIVE_SEGMENTS);
        assert!(m.segments.iter().all(|l| l.level <= MAX_LEVEL));
        assert!(!m.segments.windows(2).any(|w| w[0].seq >= w[1].seq));
        let reencoded = m.encode().expect("decoded manifest must re-encode");
        assert_eq!(Manifest::decode(&reencoded), Some(m));
    }

    if data.len() >= 64 {
        let row = decode_row(&data[..64]);
        assert_eq!(row.key_slice, 0);
    }

    if data.len() == BLOCK {
        assert_parse_block_contract(data);
    }
    let mut padded = [0u8; BLOCK];
    let ncopy = data.len().min(BLOCK);
    padded[..ncopy].copy_from_slice(&data[..ncopy]);
    assert_parse_block_contract(&padded);

    // Round-trip encoded segment data block and verify single-bit CRC corruption fails.
    let byte = |i: usize| data.get(i).copied().unwrap_or(0);
    let u64_from = |start: usize| {
        let mut b = [0u8; 8];
        for (idx, slot) in b.iter_mut().enumerate() {
            *slot = byte(start + idx);
        }
        u64::from_le_bytes(b)
    };
    let k1 = sort_key(1, &[b'a', byte(0)]);
    let mut k2 = sort_key(1, &[b'b', byte(1)]);
    if k2 <= k1 {
        k2.push(0);
    }
    let meta = ObjectMeta {
        key_hash: u64_from(0),
        bucket_flags: u64_from(8),
        vol_offset: u64_from(16),
        size: u64_from(24),
        etag_hi: u64_from(32),
        etag_lo: u64_from(40),
        created_at: u64_from(48),
        key_slice: 0,
    };
    let entries = vec![
        SegEntry {
            key: k1,
            entry: Entry::Row(meta),
        },
        SegEntry {
            key: k2,
            entry: Entry::Tombstone,
        },
    ];
    let mut seg = encode_segment(u64_from(0).max(1), u64_from(8), &entries)
        .expect("encode_segment round-trip");
    let block1 = &seg[BLOCK..2 * BLOCK];
    assert_eq!(
        parse_block(block1, 0).expect("encoded block must parse back"),
        entries
    );
    seg[2 * BLOCK - 1] ^= 1;
    assert!(
        parse_block(&seg[BLOCK..2 * BLOCK], 0).is_err(),
        "corrupted CRC must fail parse_block"
    );

    // Round-trip encoded manifest and verify CRC corruption & truncation return None.
    let n_seg = (byte(2) % 4) as usize;
    let mut seq = u64_from(4).clamp(1, u64::MAX - 2048);
    let mut segs = Vec::with_capacity(n_seg);
    for idx in 0..n_seg {
        segs.push(Live {
            seq,
            level: byte(3 + idx) % (MAX_LEVEL + 1),
        });
        seq += 1 + (byte(7 + idx) as u64);
    }
    let manifest = Manifest {
        generation: u64_from(12),
        replay_from: ReplayFrom {
            volume_id: u32::from(byte(13)),
            offset: u64_from(14),
        },
        next_seq: seq,
        segments: segs,
    };
    let mut enc = manifest.encode().expect("manifest encode");
    assert_eq!(Manifest::decode(&enc), Some(manifest));
    let trunc_len = enc.len() - 1;
    assert_eq!(Manifest::decode(&enc[..trunc_len]), None);
    enc[trunc_len] ^= 1;
    assert_eq!(Manifest::decode(&enc), None);
}

fn pct_encode(s: &str, keep_slash: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (keep_slash && b == b'/')
        {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    out
}

fn expected_copy_source_range(raw: &str) -> Result<(u64, u64), ()> {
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

/// Oracle for `copy_source` (#152, #445):
/// - `parse_copy_source` and `parse_copy_source_range` never panic on arbitrary bytes.
/// - Any parsed `ParsedCopySource` re-encoded (percent-encoding the key, keeping `/`) parses back identically.
/// - Empty bucket or key inputs are always refused (`None`).
/// - `parse_copy_source_range` accepts `bytes=first-last` iff both sides are ASCII decimal digits with `first <= last`.
pub fn check_copy_source(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Some(parsed) = parse_copy_source(&text) {
        assert!(!parsed.bucket.is_empty());
        assert!(!parsed.key.is_empty());
        assert!(!parsed.bucket.contains('/'));
        let mut reencoded = format!(
            "{}/{}",
            pct_encode(&parsed.bucket, false),
            pct_encode(&parsed.key, true)
        );
        if let Some(ref vid) = parsed.version_id {
            reencoded.push_str("?versionId=");
            reencoded.push_str(&pct_encode(vid, false));
        }
        assert_eq!(
            parse_copy_source(&reencoded),
            Some(parsed),
            "copy source round-trip mismatch for {:?} -> {:?}",
            text,
            reencoded
        );
    }

    for empty in ["", "/b", "/b/", "b/", "/", "///k"] {
        assert_eq!(parse_copy_source(empty), None, "must refuse {:?}", empty);
    }

    let range_got = parse_copy_source_range(&text);
    let range_want = expected_copy_source_range(&text);
    assert_eq!(
        range_got, range_want,
        "parse_copy_source_range mismatch for {:?}",
        text
    );
    if let Ok((first, last)) = range_got {
        assert!(first <= last);
        assert_eq!(
            parse_copy_source_range(&format!("bytes={}-{}", first, last)),
            Ok((first, last))
        );
    }
}

/// Oracle for `precondition_headers` (#181, #446):
/// - `parse_http_date`, `parse_http_date_or_iso`, and `etag_matches` never panic on arbitrary bytes.
/// - `parse_http_date` accepts everything `format_http_date` produces by round-trip (`parse(format(t)) == Some(t)`).
/// - `etag_matches` matches a target ETag appearing quoted anywhere in a comma-separated list, and `*` for existing objects.
pub fn check_precondition_headers(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Some(secs) = parse_http_date(&text) {
        let formatted = format_http_date(secs);
        assert_eq!(
            parse_http_date(&formatted),
            Some(secs),
            "parse_http_date round-trip failed for {:?} -> {:?}",
            text,
            formatted
        );
    }
    let _ = parse_http_date_or_iso(&text);

    let mut ts_bytes = [0u8; 8];
    for (i, &b) in data.iter().take(8).enumerate() {
        ts_bytes[i] = b;
    }
    let derived_ts = u64::from_le_bytes(ts_bytes);
    for ts in [derived_ts, 0u64, u64::MAX] {
        let formatted = format_http_date(ts);
        assert_eq!(parse_http_date(&formatted), Some(ts));
        assert_eq!(parse_http_date_or_iso(&formatted), Some(ts));
    }

    if let Ok(hv) = HeaderValue::from_bytes(data) {
        let mut hdrs = HeaderMap::new();
        hdrs.insert("if-match", hv.clone());
        hdrs.insert("if-none-match", hv.clone());
        let _ = etag_matches(&hdrs, "if-match", "\"abc\"", true);
        let _ = etag_matches(&hdrs, "if-none-match", "\"abc\"", false);

        if let Ok(hv_str) = hv.to_str() {
            for item in hv_str.split(',') {
                let trimmed = item.trim();
                if !trimmed.is_empty()
                    && !trimmed.starts_with("W/")
                    && !trimmed.starts_with("w/")
                    && trimmed != "*"
                {
                    let unquoted = trimmed.trim_matches('"');
                    if !unquoted.is_empty() && unquoted.trim() == unquoted && !unquoted.contains('"')
                    {
                        assert!(
                            etag_matches(&hdrs, "if-match", unquoted, true),
                            "expected unquoted {:?} to match list {:?}",
                            unquoted,
                            hv_str
                        );
                        assert!(
                            etag_matches(&hdrs, "if-match", &format!("\"{}\"", unquoted), true),
                            "expected quoted {:?} to match list {:?}",
                            unquoted,
                            hv_str
                        );
                    }
                }
            }
        }
    }

    let tok = if data.is_empty() {
        "abc123".to_string()
    } else {
        data.iter()
            .take(4)
            .map(|b| format!("{:02x}", b))
            .collect::<String>()
    };
    let quoted = format!("\"{}\"", tok);
    let facts = ObjectFacts {
        etag: quoted.clone(),
        last_modified_secs: 1_794_268_800,
    };
    for list in [
        format!("\"other\", {}", quoted),
        format!("{}, \"other\"", quoted),
        format!("\"x\", \"y\", {}, \"z\"", quoted),
        "*".to_string(),
    ] {
        let hv = HeaderValue::from_str(&list).unwrap();
        let mut h = HeaderMap::new();
        h.insert("if-match", hv.clone());
        h.insert("if-none-match", hv);
        assert!(etag_matches(&h, "if-match", &quoted, true));
        assert!(etag_matches(&h, "if-none-match", &quoted, false));
    }

    let mut star = HeaderMap::new();
    star.insert("if-match", HeaderValue::from_static("*"));
    assert_eq!(precondition(&star, Some(&facts), false), PreconditionOutcome::Proceed);
    assert_eq!(
        precondition(&star, None, false),
        PreconditionOutcome::PreconditionFailed
    );
}

/// Oracle for `sse_headers` (#121):
/// - Arbitrary header values and `TAG_SSE` blobs never panic.
/// - Valid SSE-C headers always decode a 32-byte key and canonical MD5; valid `SseAttr` encodes to 80 bytes and round-trips.
pub fn check_sse_headers(data: &[u8]) {
    use s3_server::sse::{
        authorize_read_sse, authorize_read_ssec, bucket_encryption_xml, parse_bucket_encryption_xml,
        parse_copy_source_sse_c, parse_kms_context, parse_read_sse_headers, parse_write_sse_headers,
        parse_write_sse_request, SseAttr, SseKmsStore, SseMasterKey, HDR_COPY_SSE_C_ALGO,
        HDR_COPY_SSE_C_KEY, HDR_COPY_SSE_C_KEY_MD5, HDR_SSE, HDR_SSE_C_ALGO, HDR_SSE_C_KEY,
        HDR_SSE_C_KEY_MD5, HDR_SSE_KMS_CONTEXT, HDR_SSE_KMS_KEY_ID, SSE_KMS_MIN_ATTR_LEN,
        SSE_S3_ATTR_LEN,
    };

    let _ = SseAttr::decode(data);
    let _ = SseAttr::plaintext_size_from_raw(data);

    let text = String::from_utf8_lossy(data);
    let _ = SseMasterKey::parse(data);
    let _ = SseKmsStore::parse_toml(data);
    if let Ok(cfg) = parse_bucket_encryption_xml(&text) {
        let round = bucket_encryption_xml(&cfg);
        assert_eq!(parse_bucket_encryption_xml(&round).unwrap(), cfg);
    }
    let mut parts = text.split('\n');
    let alg = parts.next().unwrap_or("");
    let key = parts.next().unwrap_or("");
    let md5 = parts.next().unwrap_or("");
    let sse = parts.next();
    let kms = parts.next();
    let kms_ctx = parts.next();

    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(alg) {
        if !alg.is_empty() {
            headers.insert(HDR_SSE_C_ALGO, v.clone());
            headers.insert(HDR_COPY_SSE_C_ALGO, v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(key) {
        if !key.is_empty() {
            headers.insert(HDR_SSE_C_KEY, v.clone());
            headers.insert(HDR_COPY_SSE_C_KEY, v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(md5) {
        if !md5.is_empty() {
            headers.insert(HDR_SSE_C_KEY_MD5, v.clone());
            headers.insert(HDR_COPY_SSE_C_KEY_MD5, v);
        }
    }
    if let Some(s) = sse.filter(|s| !s.is_empty()) {
        if let Ok(v) = HeaderValue::from_str(s) {
            headers.insert(HDR_SSE, v);
        }
    }
    if let Some(k) = kms.filter(|s| !s.is_empty()) {
        if let Ok(v) = HeaderValue::from_str(k) {
            headers.insert(HDR_SSE_KMS_KEY_ID, v);
        }
    }
    if let Some(ctx) = kms_ctx.filter(|s| !s.is_empty()) {
        if let Ok(v) = HeaderValue::from_str(ctx) {
            headers.insert(HDR_SSE_KMS_CONTEXT, v);
        }
        let _ = parse_kms_context(ctx);
    }

    let w = parse_write_sse_headers(&headers);
    let wr = parse_write_sse_request(&headers);
    let r = parse_read_sse_headers(&headers);
    let cp = parse_copy_source_sse_c(&headers);

    if let Ok(Some(ref ssec_key)) = w {
        let attr = SseAttr::new_ssec(ssec_key, false, data.len() as u64).expect("SseAttr::new_ssec");
        let encoded = attr.encode();
        assert_eq!(encoded.len(), s3_server::sse::SSE_C_ATTR_LEN);
        assert_eq!(SseAttr::decode(&encoded).unwrap(), attr);
        assert_eq!(SseAttr::plaintext_size_from_raw(&encoded), Some(data.len() as u64));
        assert!(authorize_read_ssec(Some(&attr), Some(ssec_key)).is_ok());
        assert!(authorize_read_ssec(Some(&attr), None).is_err());
    }
    let mk = SseMasterKey::from_raw([0x33u8; 32]);
    let (s3_attr, _) = SseAttr::new_sses3(&mk, false, data.len() as u64).expect("SseAttr::new_sses3");
    let s3_enc = s3_attr.encode();
    assert_eq!(s3_enc.len(), SSE_S3_ATTR_LEN);
    assert_eq!(SseAttr::decode(&s3_enc).unwrap(), s3_attr);
    assert_eq!(SseAttr::plaintext_size_from_raw(&s3_enc), Some(data.len() as u64));
    assert!(authorize_read_sse(Some(&s3_attr), None, Some(&mk), None).is_ok());
    assert!(authorize_read_sse(Some(&s3_attr), None, None, None).is_err());

    let kms_store =
        SseKmsStore::from_map([("testkey-1".to_string(), SseMasterKey::from_raw([0x44u8; 32]))].into_iter().collect());
    let ctx_json = kms_ctx.and_then(|c| parse_kms_context(c).ok()).unwrap_or_default();
    let (kms_attr, _) =
        SseAttr::new_ssekms(&kms_store, "testkey-1", &ctx_json, false, data.len() as u64).expect("SseAttr::new_ssekms");
    let kms_enc = kms_attr.encode();
    assert!(kms_enc.len() >= SSE_KMS_MIN_ATTR_LEN);
    assert_eq!(SseAttr::decode(&kms_enc).unwrap(), kms_attr);
    assert_eq!(SseAttr::plaintext_size_from_raw(&kms_enc), Some(data.len() as u64));
    assert!(authorize_read_sse(Some(&kms_attr), None, None, Some(&kms_store)).is_ok());
    assert!(authorize_read_sse(Some(&kms_attr), None, None, None).is_err());
    let _ = (wr, r, cp);
}

/// Oracle for `compress` (#51, #501, #804):
/// - `logical_size`, `decode`, and `decode_range` never panic on truncated headers,
///   corrupt block tables, oversized block sizes/lengths, bad zstd frames/checksums, or trailing bytes.
/// - Any payload that decodes whole also decodes every range identically to the slice of the whole object.
/// - `encode` output always round-trips through `logical_size`, `decode`, and `decode_range`.
pub fn check_compress(data: &[u8]) {
    use s3_server::compress;

    if data.len() < 16 {
        let _ = compress::logical_size(data);
        let _ = compress::decode(data);
        let _ = compress::decode_range(data, 0, 1024);
        return;
    }

    let (head, payload) = data.split_at(16);
    let start = u64::from_le_bytes(head[0..8].try_into().unwrap()) % (1 << 20);
    let end = u64::from_le_bytes(head[8..16].try_into().unwrap()) % (1 << 20);

    let size_hdr = compress::logical_size(payload);
    let range = compress::decode_range(payload, start, end);
    if let Ok(whole) = compress::decode(payload) {
        assert_eq!(size_hdr, Some(whole.len() as u64), "logical_size header must match decoded length");
        let (part, _) = range.expect("a payload that decodes whole decodes by range");
        let lo = (start as usize).min(whole.len());
        let hi = (end as usize).min(whole.len()).max(lo);
        assert_eq!(part, whole[lo..hi], "range {}..{} differs from the whole object", start, end);
    }

    if let Some(enc) = compress::encode(payload) {
        assert_eq!(compress::logical_size(&enc), Some(payload.len() as u64));
        assert_eq!(compress::decode(&enc).expect("encode output decodes"), payload);
        let (part, _) = compress::decode_range(&enc, start, end).expect("encode output decodes by range");
        let lo = (start as usize).min(payload.len());
        let hi = (end as usize).min(payload.len()).max(lo);
        assert_eq!(part, payload[lo..hi], "encoded range {}..{} differs from payload", start, end);
    }
}

/// Oracle for `sse_payload` (#121, #881):
/// - Corrupted `AWE1`/`AWE2` headers, truncated chunks, `TAG_SSE` blobs, and arbitrary ciphertext
///   never panic in `parse_awe1_header`, `parse_awe2_header`, `decrypt_full*`, `decrypt_range_from_chunks*`,
///   `Awe1ChunkTransform`, `Awe2ChunkTransform`, `SseAttr::decode`, or `SseAttr::plaintext_size_from_raw`.
pub fn check_sse_payload(data: &[u8]) {
    use s3_server::sse::{
        decrypt_full, decrypt_full_awe2, decrypt_range_from_chunks, decrypt_range_from_chunks_awe2,
        encrypt_full, encrypt_full_awe2, parse_awe1_header, parse_awe2_header, Awe1ChunkTransform,
        Awe2ChunkTransform, SseAttr, SseDek, SseObjectContext, AWE1_CHUNK_STORED, AWE1_HEADER_LEN,
        AWE2_HEADER_LEN,
    };
    use s3_server::stream_read::ChunkTransform;

    let dek = SseDek::from_raw([0x42u8; 32]);
    let ctx = SseObjectContext::new(7, "fuzz/key", 99);

    // TAG_SSE v1/v2/v3 parser fuzzing + round-trip consistency
    if let Ok(attr) = SseAttr::decode(data) {
        let re = attr.encode();
        assert_eq!(re.as_slice(), data, "TAG_SSE decode->encode must be identity");
        assert_eq!(SseAttr::plaintext_size_from_raw(data), Some(attr.plaintext_size()));
    } else {
        let _ = SseAttr::plaintext_size_from_raw(data);
    }

    let _ = parse_awe1_header(data);
    let _ = decrypt_full(&dek, None, 0, data.len() as u64, data);
    if data.len() >= AWE1_HEADER_LEN {
        if let Ok((plen, prefix)) = parse_awe1_header(data) {
            let chunk_bytes = &data[AWE1_HEADER_LEN..];
            let capped = plen.min(64 * 1024 * 8);
            let _ = decrypt_range_from_chunks(&dek, prefix, 0, capped, 0, capped, 0, chunk_bytes);
            if let Ok(xform) = Awe1ChunkTransform::new(dek.clone(), prefix, 0, capped, 0, capped) {
                let off = if data.len() % 2 == 0 { 0 } else { AWE1_CHUNK_STORED as u64 };
                let _ = xform.transform(off, chunk_bytes.to_vec().into());
            }
        }
    }

    let _ = parse_awe2_header(data);
    let _ = decrypt_full_awe2(&dek, &ctx, None, 0, data.len() as u64, data);
    if data.len() >= AWE2_HEADER_LEN {
        if let Ok((plen, prefix)) = parse_awe2_header(data) {
            let chunk_bytes = &data[AWE2_HEADER_LEN..];
            let capped = plen.min(64 * 1024 * 8);
            let _ = decrypt_range_from_chunks_awe2(&dek, &ctx, prefix, 0, capped, 0, capped, 0, chunk_bytes);
            if let Ok(xform) = Awe2ChunkTransform::new(&dek, ctx.to_owned_ctx(), prefix, 0, capped, 0, capped) {
                let off = if data.len() % 2 == 0 { 0 } else { AWE1_CHUNK_STORED as u64 };
                let _ = xform.transform(off, chunk_bytes.to_vec().into());
            }
        }
    }

    // Mutation round-trip: encrypt a small prefix in both AWE1 and AWE2.
    let sample = &data[..data.len().min(256)];
    let (ct, _) = encrypt_full(&dek, [1, 2, 3, 4], 0, sample).unwrap();
    assert_eq!(decrypt_full(&dek, Some([1, 2, 3, 4]), 0, sample.len() as u64, &ct).unwrap(), sample);

    let p2 = [1, 2, 3, 4, 5, 6, 7, 8];
    let (ct2, _) = encrypt_full_awe2(&dek, &ctx, p2, 0, sample).unwrap();
    assert_eq!(decrypt_full_awe2(&dek, &ctx, Some(p2), 0, sample.len() as u64, &ct2).unwrap(), sample);
}

/// Oracle for `acl_xml`.
pub fn check_acl_xml(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Ok(acp) = s3_server::acl::parse_acl_xml_structural(&text) {
        let xml = s3_server::acl::render_acl_xml(&acp);
        let again = s3_server::acl::parse_acl_xml_structural(&xml).expect("canonical ACL XML reparses");
        assert_eq!(again.owner, acp.owner);
        let mut a = acp.grants.clone();
        let mut b = again.grants.clone();
        a.sort_by_key(|g| format!("{:?}", g));
        b.sort_by_key(|g| format!("{:?}", g));
        assert_eq!(a, b, "same grants");
        assert_eq!(s3_server::acl::render_acl_xml(&again), xml, "render is a fixed point");
    }
    if let Ok(own) = s3_server::acl::parse_ownership_xml(&text) {
        let xml = s3_server::acl::render_ownership_xml(own);
        assert_eq!(s3_server::acl::parse_ownership_xml(&xml), Ok(own));
    }
    if let Ok(pab) = s3_server::acl::parse_pab_xml(&text) {
        let xml = s3_server::acl::render_pab_xml(pab);
        assert_eq!(s3_server::acl::parse_pab_xml(&xml), Ok(pab));
    }
}

/// Oracle for `attrs_block` (#150, #203).
pub fn check_attrs_block(data: &[u8]) {
    use s3_server::attrs::{decode_attr_update, encode_attr_update, Attrs};
    if let Ok(a) = Attrs::decode(data) {
        let again = a.encode().expect("a decoded block fits");
        assert_eq!(&again[..], data, "decode then encode is the identity");
        assert_eq!(Attrs::decode(&again).unwrap(), a);
    }
    if let Ok((vid, upd)) = decode_attr_update(data) {
        let again = encode_attr_update(vid, &upd).expect("a decoded update fits");
        assert_eq!(&again[..], data, "update decode then encode is the identity");
        assert_eq!(decode_attr_update(&again).unwrap(), (vid, upd));
    }
    let mut built = Attrs::new();
    for (i, piece) in data.chunks(7).enumerate().take(64) {
        built.set(i as u16 * 3, piece);
    }
    if let Ok(block) = built.encode() {
        assert_eq!(Attrs::decode(&block).unwrap(), built);
    }
    let vid = if data.len() >= 8 {
        u64::from_le_bytes(data[..8].try_into().unwrap())
    } else {
        0
    };
    if let Ok(payload) = encode_attr_update(vid, &built) {
        assert_eq!(decode_attr_update(&payload).unwrap(), (vid, built));
    }
}

/// Oracle for `attrs_values` (#221).
pub fn check_attrs_values(data: &[u8]) {
    use s3_server::attrs::{decode_tags, encode_tags, Attrs, TAG_CHECKSUM, TAG_PART_SIZES, TAG_USER_META};
    let Some((&selector, rest)) = data.split_first() else {
        return;
    };
    match selector % 4 {
        0 => {
            if let Ok(tags) = decode_tags(rest) {
                let reencoded = encode_tags(&tags);
                assert_eq!(decode_tags(&reencoded).unwrap(), tags);
            }
        }
        1 => {
            let mut a = Attrs::new();
            a.set(TAG_PART_SIZES, rest);
            if let Some(sizes) = a.part_sizes() {
                let mut b = Attrs::new();
                b.set_part_sizes(&sizes);
                assert_eq!(b.part_sizes(), Some(sizes));
            }
        }
        2 => {
            let mut a = Attrs::new();
            a.set(TAG_USER_META, rest);
            let meta = a.user_meta();
            let mut b = Attrs::new();
            b.set_user_meta(meta.iter().copied());
            assert_eq!(b.user_meta(), meta);
        }
        3 => {
            let mut a = Attrs::new();
            a.set(TAG_CHECKSUM, rest);
            if let Some((alg, cksum_type, val)) = a.checksum() {
                let mut b = Attrs::new();
                b.set_checksum(alg, cksum_type, val);
                assert_eq!(b.checksum(), Some((alg, cksum_type, val)));
            }
        }
        _ => unreachable!(),
    }
}

/// Oracle for `authz` (#533).
pub fn check_authz(data: &[u8]) {
    use s3_server::authz::{
        authorize, AclGrant, AclGrants, AuthzContext, BucketOwnership, BucketPolicyDecision,
        BucketTarget, Decision, Grantee, ObjectTarget, PolicyMatch, PublicAccessBlock, Reason,
    };
    use s3_server::iam::{Principal, ROOT_ACCOUNT};
    use s3_server::ops::{spec, AclPermission, Operation, TargetKind, OPS};
    use std::marker::PhantomData;

    struct Cursor<'a>(&'a [u8]);
    impl<'a> Cursor<'a> {
        fn next_u8(&mut self) -> u8 {
            if let Some((&b, rest)) = self.0.split_first() {
                self.0 = rest;
                b
            } else {
                0
            }
        }
        fn next_bool(&mut self) -> bool {
            (self.next_u8() & 1) == 1
        }
    }

    fn decode_principal(c: &mut Cursor<'_>) -> Principal {
        match c.next_u8() % 5 {
            0 => Principal::Root,
            1 => Principal::Anonymous,
            2 => Principal::User {
                account: "acct-a".to_string(),
                name: "alice".to_string(),
                id: "id-a".to_string(),
            },
            3 => Principal::User {
                account: "acct-b".to_string(),
                name: "bob".to_string(),
                id: "id-b".to_string(),
            },
            _ => Principal::User {
                account: ROOT_ACCOUNT.to_string(),
                name: "sub".to_string(),
                id: "id-root-sub".to_string(),
            },
        }
    }

    fn decode_account(b: u8) -> &'static str {
        match b % 3 {
            0 => "acct-a",
            1 => "acct-b",
            _ => "",
        }
    }

    fn decode_acl(c: &mut Cursor<'_>) -> AclGrants {
        let n = (c.next_u8() % 6) as usize;
        let mut grants = Vec::with_capacity(n);
        for _ in 0..n {
            let grantee = match c.next_u8() % 6 {
                0 => Grantee::CanonicalUser("id-a".to_string()),
                1 => Grantee::CanonicalUser("id-b".to_string()),
                2 => Grantee::CanonicalUser("id-root-sub".to_string()),
                3 => Grantee::CanonicalUser(ROOT_ACCOUNT.to_string()),
                4 => Grantee::AuthenticatedUsers,
                _ => Grantee::AllUsers,
            };
            let permission = match c.next_u8() % 5 {
                0 => AclPermission::Read,
                1 => AclPermission::Write,
                2 => AclPermission::ReadAcp,
                3 => AclPermission::WriteAcp,
                _ => AclPermission::FullControl,
            };
            grants.push(AclGrant { grantee, permission });
        }
        AclGrants { grants }
    }

    fn strip_public_acls(acl: &AclGrants) -> AclGrants {
        AclGrants {
            grants: acl
                .grants
                .iter()
                .filter(|g| matches!(g.grantee, Grantee::CanonicalUser(_)))
                .cloned()
                .collect(),
        }
    }

    fn acl_grants_principal(acl: &AclGrants, principal: &Principal) -> bool {
        let pid = principal.canonical_id();
        acl.grants.iter().any(|g| match &g.grantee {
            Grantee::CanonicalUser(id) => pid.is_some_and(|p| p == id),
            Grantee::AuthenticatedUsers => !matches!(principal, Principal::Anonymous),
            Grantee::AllUsers => true,
        })
    }

    fn norm_owner(s: &str) -> &str {
        if s.is_empty() { ROOT_ACCOUNT } else { s }
    }

    fn op_forbids_acl(op: Operation) -> bool {
        matches!(
            op,
            Operation::PutBucketVersioning
                | Operation::PutBucketLifecycle
                | Operation::DeleteBucketLifecycle
                | Operation::PutBucketCors
                | Operation::DeleteBucketCors
                | Operation::PutBucketTagging
                | Operation::DeleteBucketTagging
                | Operation::PutObjectLockConfiguration
                | Operation::GetBucketPolicy
                | Operation::PutBucketPolicy
                | Operation::DeleteBucketPolicy
                | Operation::GetBucketPolicyStatus
                | Operation::GetBucketOwnershipControls
                | Operation::PutBucketOwnershipControls
                | Operation::DeleteBucketOwnershipControls
                | Operation::GetPublicAccessBlock
                | Operation::PutPublicAccessBlock
                | Operation::DeletePublicAccessBlock
        )
    }

    let mut c = Cursor(data);
    let principal = decode_principal(&mut c);
    let op = OPS[(c.next_u8() as usize) % OPS.len()].op;
    let has_bucket = c.next_bool();
    let has_object = c.next_bool();

    let b_owner = decode_account(c.next_u8());
    let ownership = match c.next_u8() % 3 {
        0 => BucketOwnership::BucketOwnerEnforced,
        1 => BucketOwnership::BucketOwnerPreferred,
        _ => BucketOwnership::ObjectWriter,
    };
    let pab = PublicAccessBlock {
        block_public_acls: c.next_bool(),
        ignore_public_acls: c.next_bool(),
        block_public_policy: c.next_bool(),
        restrict_public_buckets: c.next_bool(),
    };
    let b_pol = BucketPolicyDecision {
        explicit_deny: c.next_bool(),
        allow: c.next_bool(),
        is_public: c.next_bool(),
        conditions_hold: c.next_bool(),
    };
    let b_acl = decode_acl(&mut c);
    let b_target = BucketTarget {
        name: "fuzz-bkt",
        owner_account: b_owner,
        ownership,
        public_access_block: pab,
        policy: b_pol,
        acl: &b_acl,
    };

    let o_owner = decode_account(c.next_u8());
    let o_acl = decode_acl(&mut c);
    let o_target = ObjectTarget {
        key: "obj",
        owner_account: o_owner,
        acl: &o_acl,
    };

    let identity_policy = match c.next_u8() % 3 {
        0 => PolicyMatch::NoOpinion,
        1 => PolicyMatch::Allow,
        _ => PolicyMatch::ExplicitDeny,
    };
    let ctx = AuthzContext {
        identity_policy,
        _marker: PhantomData,
    };

    let b_opt = has_bucket.then_some(&b_target);
    let o_opt = has_object.then_some(&o_target);

    let dec = authorize(&principal, op, b_opt, o_opt, &ctx);

    let root_policy_recovery = matches!(principal, Principal::Root)
        && b_opt.is_some()
        && matches!(
            op,
            Operation::GetBucketPolicy | Operation::PutBucketPolicy | Operation::DeleteBucketPolicy
        );
    let id_deny =
        matches!(principal, Principal::User { .. }) && identity_policy == PolicyMatch::ExplicitDeny;
    let bkt_deny = b_opt.is_some_and(|b| b.policy.explicit_deny) && !root_policy_recovery;
    if id_deny || bkt_deny {
        assert!(!dec.is_allowed(), "invariant 1 (explicit deny wins) failed: {:?}", dec);
    }

    if let (Principal::User { account: caller_acct, .. }, Some(b)) = (&principal, b_opt) {
        let sp = spec(op);
        let b_norm = norm_owner(b.owner_account);
        let caller_owns_bkt = caller_acct == b_norm;
        let obj_owned_by_caller = sp.target == TargetKind::Object
            && b.ownership != BucketOwnership::BucketOwnerEnforced
            && o_opt.is_some_and(|o| !o.owner_account.is_empty() && o.owner_account == caller_acct);
        let eff_acl = match sp.target {
            TargetKind::Object => o_opt.map(|o| o.acl).unwrap_or(b.acl),
            _ => b.acl,
        };
        let bkt_pol_allows = b.policy.allow && b.policy.conditions_hold;
        if sp.target != TargetKind::Service
            && !caller_owns_bkt
            && !obj_owned_by_caller
            && !bkt_pol_allows
            && !acl_grants_principal(eff_acl, &principal)
        {
            assert!(!dec.is_allowed(), "invariant 2 (cross-account isolation) failed: {:?}", dec);
        }
    }

    if matches!(principal, Principal::Anonymous) && dec.is_allowed() {
        assert!(
            matches!(dec, Decision::Allow(Reason::BucketPolicy | Reason::Acl)),
            "invariant 3 (anonymous allow reason) failed: {:?}",
            dec
        );
    }

    if spec(op).acl_permission.is_none()
        || op_forbids_acl(op)
        || b_opt.is_some_and(|b| b.ownership == BucketOwnership::BucketOwnerEnforced)
    {
        assert_ne!(dec.reason(), Reason::Acl, "invariant 4 (no ACL allowed) failed: {:?}", dec);
    }

    if let Some(b) = b_opt {
        if b.public_access_block.ignore_public_acls && dec == Decision::Allow(Reason::Acl) {
            let b_acl_priv = strip_public_acls(b.acl);
            let o_acl_priv = o_opt.map(|o| strip_public_acls(o.acl));
            let b_priv = BucketTarget { acl: &b_acl_priv, ..b.clone() };
            let o_priv = o_opt.zip(o_acl_priv.as_ref()).map(|(o, a)| ObjectTarget { acl: a, ..o.clone() });
            let dec_priv = authorize(&principal, op, Some(&b_priv), o_priv.as_ref(), &ctx);
            assert_eq!(dec_priv, Decision::Allow(Reason::Acl), "invariant 5a (ignore_public_acls) failed");
        }
        let caller_owns_bkt = principal.account().is_some_and(|ca| ca == norm_owner(b.owner_account));
        if b.public_access_block.restrict_public_buckets && b.policy.is_public && !caller_owns_bkt {
            assert_ne!(dec, Decision::Allow(Reason::BucketPolicy), "invariant 5b (restrict_public_buckets) failed");
        }
    }

    if !dec.is_allowed() {
        let dec_id_deny = authorize(
            &principal,
            op,
            b_opt,
            o_opt,
            &AuthzContext { identity_policy: PolicyMatch::ExplicitDeny, _marker: PhantomData },
        );
        assert!(!dec_id_deny.is_allowed(), "invariant 6a (monotone identity deny) failed: {:?}", dec_id_deny);
        if let Some(b) = b_opt {
            let mut b_deny = b.clone();
            b_deny.policy.explicit_deny = true;
            let dec_bkt_deny = authorize(&principal, op, Some(&b_deny), o_opt, &ctx);
            assert!(!dec_bkt_deny.is_allowed(), "invariant 6b (monotone bucket deny) failed: {:?}", dec_bkt_deny);
        }
    }
}

/// Oracle for `aws_chunked`.
pub fn check_aws_chunked(data: &[u8]) {
    use s3_server::{AuthConfig, ChunkVerifier, SigV4KeyCache};
    if let Ok(out) = s3_server::decode_aws_chunked(data) {
        assert!(out.len() <= data.len());
    }
    let cfg = AuthConfig {
        credentials: Some(("AKIAIOSFODNN7EXAMPLE".into(), "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into())),
        allow_anonymous: false,
    };
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-content-sha256", HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"));
    headers.insert("x-amz-date", HeaderValue::from_static("20261201T000000Z"));
    headers.insert(
        "authorization",
        HeaderValue::from_static(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261201/us-east-1/s3/aws4_request,SignedHeaders=host,Signature=3a6a11fa1c157527fdf9160b60f9b46edbf5afa1ad76b3ea8b2922ac1f14d9f5",
        ),
    );
    if let Some(mut verifier) = ChunkVerifier::for_request(&cfg, &headers) {
        let cache = SigV4KeyCache::new();
        if let Ok(out) = s3_server::decode_aws_chunked_with_check(data, |ev| verifier.check_event(&cache, ev)) {
            assert!(out.len() <= data.len());
        }
    }
}

/// Oracle for `bucket_policy`.
pub fn check_bucket_policy(data: &[u8]) {
    use s3_server::iam::Principal;
    use s3_server::policy::{parse_bucket_policy_for_bucket, PolicyRequestContext};
    let text = String::from_utf8_lossy(data);
    if let Ok(pol) = parse_bucket_policy_for_bucket(&text, Some("fuzz-bkt")) {
        let ctx = PolicyRequestContext::default();
        let _ = pol.evaluate(
            &Principal::Anonymous,
            &["s3:GetObject"],
            "arn:aws:s3:::fuzz-bkt/obj",
            &ctx,
        );
    }
}

/// Oracle for `iam_config` (#53, #803):
/// - `Iam::parse`, `glob_match`, and `action_match` never panic on arbitrary bytes.
/// - Every parsed user is indexed consistently, redacts its secret in `Debug`, and has
///   `evaluate_user` agree with `allows` (`Allow` iff `allows == true`).
/// - Wildcard matching invariants: `glob_match("*", s)` is always true, `glob_match(s, s)` is
///   always true, and `action_match` is ASCII case-insensitive.
pub fn check_iam_config(data: &[u8]) {
    use s3_server::authz::PolicyMatch;
    use s3_server::iam::{action_match, glob_match, Iam};

    let text = String::from_utf8_lossy(data);
    assert!(glob_match("*", &text));
    assert!(glob_match(&text, &text));
    if let Some((pat, sample)) = text.split_once('\n') {
        let m1 = action_match(pat, sample);
        let m2 = action_match(&pat.to_ascii_uppercase(), &sample.to_ascii_lowercase());
        assert_eq!(m1, m2, "action_match must be ASCII case-insensitive");
    }

    if let Ok(iam) = Iam::parse(&text) {
        let mut count = 0usize;
        for u in iam.users() {
            count += 1;
            assert!(!u.name.is_empty());
            assert!(!u.id.is_empty());
            assert!(!u.account.is_empty());
            assert!(!u.name.contains([':', '\n', '\r']));
            assert!(!u.id.contains([':', '\n', '\r']));
            assert!(!u.account.contains([':', '\n', '\r']));
            assert!(iam.user_by_name(&u.name).is_some());
            assert!(iam.user_by_id(&u.id).is_some());
            assert!(iam.user_by_account(&u.account).is_some());

            let dbg = format!("{:?}", u);
            assert!(dbg.contains("<redacted>"), "User Debug must redact secret");

            if let Some(uri) = &u.client_cert_uri {
                let found = iam.user_by_cert_uris(std::slice::from_ref(uri));
                assert!(found.is_some(), "parsed client_cert_uri must resolve back to user");
            }

            let actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"];
            let resources = [
                "arn:aws:s3:::fuzz-bkt",
                "arn:aws:s3:::fuzz-bkt/public/a",
                "arn:aws:s3:::fuzz-bkt/secret/b",
            ];
            for act in actions {
                for res in resources {
                    let m = iam.evaluate_user(&u.name, act, res);
                    assert_eq!(
                        m,
                        iam.evaluate_user(&u.name, &act.to_ascii_uppercase(), res),
                        "evaluate_user must be ASCII case-insensitive on action"
                    );
                }
            }
            let d1 = iam.may_delete_in_bucket(&u.name, "fuzz-bkt");
            let d2 = iam.may_delete_in_bucket(&u.name, "fuzz-bkt");
            assert_eq!(d1, d2);
        }
        assert_eq!(count, iam.len());
        assert_eq!(iam.is_empty(), count == 0);
        // Check `allows` agrees with `evaluate_user` for known access keys synthesized by the generator.
        for ak in ["AKFUZZ1", "AKFUZZ2", "AKADMIN", "AKREADER"] {
            if let Some(u) = iam.user(ak) {
                for (act, res) in [
                    ("s3:GetObject", "arn:aws:s3:::fuzz-bkt/public/a"),
                    ("s3:PutObject", "arn:aws:s3:::fuzz-bkt/public/a"),
                    ("s3:DeleteObject", "arn:aws:s3:::fuzz-bkt/public/a"),
                ] {
                    let allowed = iam.allows(ak, act, res);
                    let eval = iam.evaluate_user(&u.name, act, res);
                    assert_eq!(allowed, eval == PolicyMatch::Allow);
                }
            }
        }
    }
}

/// Oracle for `update_release` (#772):
/// - Release metadata, SemVer tags, `.sha256` files, HTTPS URLs/redirects, Ed25519 pubkey/sig
///   text, and CLI update args never panic on arbitrary bytes.
/// - Parsed SemVer tags round-trip canonically and form a total antisymmetric order.
/// - Parsed SHA-256 digests are 64 lowercase hex characters that round-trip via `decode_hex`/`to_lower_hex`.
/// - Accepted redirect targets always stay on `https://`.
pub fn check_update_release(data: &[u8]) {
    use s3_server::update;

    if let Ok(hex) = update::parse_sha256_file(data) {
        assert_eq!(hex.len(), 64);
        assert!(hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        let raw = update::decode_hex(&hex).expect("valid sha256 hex must decode");
        assert_eq!(raw.len(), 32);
        assert_eq!(update::to_lower_hex(&raw), hex);
    }

    if let Ok(sig) = update::parse_ed25519_sig(data) {
        assert_eq!(update::parse_ed25519_sig(&sig), Ok(sig));
        let hex_sig = update::to_lower_hex(&sig);
        assert_eq!(update::parse_ed25519_sig(hex_sig.as_bytes()), Ok(sig));
    }

    let text = String::from_utf8_lossy(data);
    if let Ok(ver) = update::SemVer::parse(&text) {
        let tag = ver.tag();
        assert_eq!(update::SemVer::parse(&tag), Ok(ver.clone()));
        assert_eq!(update::normalize_version_tag(&text), Ok(tag));
        assert_eq!(ver.cmp(&ver), std::cmp::Ordering::Equal);
    } else {
        assert!(update::normalize_version_tag(&text).is_err());
    }

    if let Ok(asset) = update::release_asset_name(&text) {
        assert!(asset.starts_with("awanfs-"));
    }

    let c1 = update::cgroup_mentions_container(&text);
    let c2 = update::cgroup_mentions_container(&text);
    assert_eq!(c1, c2);

    if let Ok(parsed) = update::parse_https_url(&text) {
        assert!(text.starts_with("https://"));
        assert!(!parsed.authority.is_empty());
        assert!(!parsed.path_and_query.is_empty());
    }

    if let Some(tag) = update::extract_tag_from_location(&text) {
        let ver = update::SemVer::parse(&tag).expect("extracted tag must parse as SemVer");
        assert_eq!(ver.tag(), tag);
    }

    if let Ok(pk) = update::parse_ed25519_pubkey_text(&text) {
        let hex_pk = update::to_lower_hex(&pk);
        assert_eq!(update::parse_ed25519_pubkey_text(&hex_pk), Ok(pk));
    }

    if let Some((a, b)) = text.split_once('\n') {
        if let Ok(resolved) = update::resolve_redirect_url(a, b) {
            assert!(
                resolved.starts_with("https://"),
                "redirect target must remain https://, got {:?}",
                resolved
            );
        }
        if let (Ok(va), Ok(vb)) = (update::SemVer::parse(a), update::SemVer::parse(b)) {
            assert_eq!(va.cmp(&vb), vb.cmp(&va).reverse());
        }
    }

    let args: Vec<String> = text.lines().take(32).map(|l| l.to_string()).collect();
    if let Ok(parsed_args) = update::parse_args(&args) {
        if let Some(v) = &parsed_args.version {
            assert!(update::SemVer::parse(v).is_ok());
        }
    }
}

/// Oracle for `server_config` (#772):
/// - `buckets.manifest` parsing, SSE-KMS TOML parsing, timeout/profile/durability/ownership
///   parsers, and CLI startup flag parsing never panic on arbitrary bytes and are deterministic.
pub fn check_server_config(data: &[u8]) {
    let text = String::from_utf8_lossy(data);

    let m1 = s3_server::bucket_config::parse_manifest(&text);
    let m2 = s3_server::bucket_config::parse_manifest(&text);
    assert_eq!(m1.is_ok(), m2.is_ok());
    if let (Ok(r1), Ok(r2)) = (m1, m2) {
        assert_eq!(r1.len(), r2.len());
    }

    let k1 = s3_server::sse::SseKmsStore::parse_toml(data);
    let k2 = s3_server::sse::SseKmsStore::parse_toml(data);
    assert_eq!(k1.is_ok(), k2.is_ok());

    let t1 = s3_server::body_timeout::parse_timeout_duration(&text);
    let t2 = s3_server::body_timeout::parse_timeout_duration(&text);
    assert_eq!(t1, t2);

    assert_eq!(
        s3_server::profile::Profile::parse(&text),
        s3_server::profile::Profile::parse(&text)
    );
    assert_eq!(
        s3_server::Durability::parse(&text),
        s3_server::Durability::parse(&text)
    );
    assert_eq!(
        s3_server::acl::parse_ownership_str(&text),
        s3_server::acl::parse_ownership_str(&text)
    );

    let cli_args: Vec<String> = text.lines().take(64).map(|l| l.to_string()).collect();
    let opts1 = s3_server::startup::parse(cli_args.clone());
    let opts2 = s3_server::startup::parse(cli_args);
    assert_eq!(opts1.port, opts2.port);
    assert_eq!(opts1.help, opts2.help);
    assert_eq!(opts1.parse_errors, opts2.parse_errors);
}

/// Oracle for `tls_load` (#772):
/// - X.509 DER URI SAN extraction, PEM certificate/key loading, client CA verifier loading, and
///   `ClientCertMode` parsing never panic on arbitrary bytes and are deterministic.
pub fn check_tls_load(data: &[u8]) {
    use s3_server::tls::{
        cert_uris, load_certified_key_from_pem, load_client_verifier_from_pem, ClientCertMode,
    };

    let u1 = cert_uris(data);
    let u2 = cert_uris(data);
    assert_eq!(u1, u2);

    let text = String::from_utf8_lossy(data);
    let mode_res = text.parse::<ClientCertMode>();
    assert_eq!(mode_res.is_ok(), text == "optional" || text == "required");

    let (cert_pem, key_pem) = if let Some(pos) = data.windows(5).position(|w| w == b"\n---\n") {
        (&data[..pos], &data[pos + 5..])
    } else {
        let mid = data.len() / 2;
        (&data[..mid], &data[mid..])
    };

    if let Ok(ck) = load_certified_key_from_pem(cert_pem, key_pem) {
        assert!(!ck.cert.is_empty());
        let _ = cert_uris(ck.cert[0].as_ref());
    }

    if let Ok(v) = load_client_verifier_from_pem(cert_pem, ClientCertMode::Optional) {
        assert!(!v.client_auth_mandatory());
    }
    if let Ok(v) = load_client_verifier_from_pem(cert_pem, ClientCertMode::Required) {
        assert!(v.client_auth_mandatory());
    }
}

/// Oracle for `cors_xml`.
pub fn check_cors_xml(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Ok(rules) = s3_server::cors::parse_cors_xml(&text) {
        let xml = s3_server::cors::cors_xml(&rules);
        let again = s3_server::cors::parse_cors_xml(&xml).expect("our own output parses");
        assert_eq!(rules, again);
    }
}

/// Oracle for `form_upload` (#193).
pub fn check_form_upload(data: &[u8]) {
    use s3_server::form_upload::{extract_boundary, FormLimits, FormParser};
    let ct = String::from_utf8_lossy(data);
    let _ = extract_boundary(&ct);

    let Some((&first, rest)) = data.split_first() else {
        return;
    };
    let chunk_size = (first as usize % 64) + 1;
    let boundary = "fuzzboundary";
    let limits = FormLimits::default();
    let bound = limits
        .max_field_bytes
        .max(limits.max_header_bytes)
        .max(boundary.len() + 4)
        + boundary.len()
        + 4;

    let mut parser = FormParser::new(boundary, limits);
    for chunk in rest.chunks(chunk_size) {
        if parser.push(chunk).is_err() {
            assert!(parser.buffered_bytes() <= bound);
            return;
        }
        assert!(parser.buffered_bytes() <= bound);
    }
    let _ = parser.finish();
    assert!(parser.buffered_bytes() <= bound);
}

/// Oracle for `cluster_rpc` (#799 Step 7):
/// - JSON deserialization of all cluster RPC request/response structs never panics on arbitrary
///   bytes and round-trips deterministically on `Ok`.
/// - Arbitrary state/event sequences into `replica_log_step`, `partition_lease_step`, and
///   `rebalance_move_step` never panic and preserve core fencing, monotonicity, and cutover
///   invariants.
pub fn check_cluster_rpc(data: &[u8]) {
    use s3_server::cluster::replication::{
        AppendNeedleHeader, FenceEpochRequest, FenceEpochResponse, InstallSealedCommitRequest,
        InstallSealedCommitResponse, ReplicaStatusRequest, ReplicaStatusResponse,
        ReplicaStatusWireRequest, ReplicateRequest, ReplicateResponse, ReplicationFrame,
        VolumeChunkHeader,
    };
    use s3_server::cluster::rlog::RlogRecord;
    use s3_server::cluster::router::{
        ClusterRequest, ClusterResponse, ForwardMeta, ForwardRequest, ForwardResponseMeta,
        ReadIndexRequest, ReadIndexResponse,
    };
    use s3_server::cluster::state::ClusterState;
    use s3_server::cluster::types::{ClusterSnapshot, ControlCommand, ControlResponse};
    use s3_server::fsm::{
        partition_lease_step, rebalance_move_step, replica_log_step, sealed_catchup_step,
        PartitionLeaseEvent, PartitionLeaseState, RebalanceMoveEvent, RebalanceMovePhase,
        ReplicaLogDecision, ReplicaLogEvent, ReplicaLogState, SealedCatchUpEvent,
        SealedCatchUpPhase, INVALID_ARGUMENT, LEASE_ACTIVE, REBALANCE_NOT_CAUGHT_UP,
        REBALANCE_TERMINAL, STALE_EPOCH,
    };

    macro_rules! check_json_rt {
        ($ty:ty) => {
            if let Ok(val) = serde_json::from_slice::<$ty>(data) {
                let encoded =
                    serde_json::to_vec(&val).expect("re-serialize decoded cluster rpc");
                let decoded: $ty = serde_json::from_slice(&encoded)
                    .expect("re-deserialize cluster rpc roundtrip");
                assert_eq!(val, decoded);
            }
        };
    }

    check_json_rt!(ReplicateRequest);
    check_json_rt!(ReplicateResponse);
    check_json_rt!(FenceEpochRequest);
    check_json_rt!(FenceEpochResponse);
    check_json_rt!(ReplicaStatusRequest);
    check_json_rt!(ReplicaStatusWireRequest);
    check_json_rt!(ReplicaStatusResponse);
    check_json_rt!(InstallSealedCommitRequest);
    check_json_rt!(InstallSealedCommitResponse);
    check_json_rt!(ForwardMeta);
    check_json_rt!(ForwardResponseMeta);
    check_json_rt!(ForwardRequest);
    check_json_rt!(ReadIndexRequest);
    check_json_rt!(ReadIndexResponse);
    check_json_rt!(ClusterRequest);
    check_json_rt!(ClusterResponse);
    check_json_rt!(ControlCommand);
    check_json_rt!(ControlResponse);
    check_json_rt!(ReplicationFrame);
    check_json_rt!(ClusterSnapshot);

    // Binary v2 wire decoders must never panic and must round-trip deterministically on Ok.
    if let Ok(hdr) = AppendNeedleHeader::decode(data) {
        let enc = hdr.encode();
        let dec = AppendNeedleHeader::decode(&enc).expect("re-decode AppendNeedleHeader");
        assert_eq!(hdr, dec);
    }
    if let Ok(vhdr) = VolumeChunkHeader::decode(data) {
        let enc = vhdr.encode();
        let dec = VolumeChunkHeader::decode(&enc).expect("re-decode VolumeChunkHeader");
        assert_eq!(vhdr, dec);
    }
    if let Ok((rec, _)) = RlogRecord::decode(data) {
        let enc = rec.encode().expect("re-encode RlogRecord");
        let (dec, consumed) = RlogRecord::decode(&enc).expect("re-decode RlogRecord");
        assert_eq!(consumed, enc.len());
        assert_eq!(rec, dec);
    }

    if let Ok(cmd) = serde_json::from_slice::<ControlCommand>(data) {
        let mut st = ClusterState::default();
        let _resp = st.apply(cmd);
    }

    // Drive sealed_catchup_step through arbitrary event bytes and verify monotonic/safe transitions.
    let mut sc_phase = SealedCatchUpPhase::Idle;
    for &b in data.iter().take(32) {
        let ev = match b % 8 {
            0 => SealedCatchUpEvent::Start,
            1 => SealedCatchUpEvent::ChunkVerified,
            2 => SealedCatchUpEvent::AllVolumesDownloaded,
            3 => SealedCatchUpEvent::VolumesVerified,
            4 => SealedCatchUpEvent::TailReplayed {
                digest_matches: (b & 8) != 0,
            },
            5 => SealedCatchUpEvent::TransferError,
            6 => SealedCatchUpEvent::CapExceeded,
            _ => SealedCatchUpEvent::Reset,
        };
        if let Ok(next) = sealed_catchup_step(sc_phase, ev) {
            sc_phase = next;
        }
    }

    // Drive arbitrary event sequences into replica_log_step, partition_lease_step, and
    // rebalance_move_step, asserting safety invariants on every transition.
    let mut repl_state = ReplicaLogState::default();
    let mut lease_state = PartitionLeaseState::default();
    let mut reb_phase = RebalanceMovePhase::Planned;

    for chunk in data.chunks(4).take(64) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let b3 = *chunk.get(3).unwrap_or(&0);

        // 1. replica_log_step: epoch fencing and monotonic max_seen_epoch.
        let epoch = u64::from(b1 % 8);
        let seq = u64::from(b2 % 16);
        let repl_ev = if b0 & 1 == 0 {
            ReplicaLogEvent::ApplyFrame { epoch, seq }
        } else {
            ReplicaLogEvent::AdvanceEpoch { epoch }
        };
        let repl_res = replica_log_step(repl_state, repl_ev);
        if epoch == 0 || epoch < repl_state.max_seen_epoch {
            assert_eq!(
                repl_res,
                Err(STALE_EPOCH),
                "replica_log_step must always fence epoch={epoch} < max_seen={}",
                repl_state.max_seen_epoch
            );
        } else if matches!(repl_ev, ReplicaLogEvent::ApplyFrame { seq: 0, .. }) {
            assert_eq!(repl_res, Err(INVALID_ARGUMENT));
        }
        match repl_res {
            Ok(
                ReplicaLogDecision::Applied(next)
                | ReplicaLogDecision::IdempotentDuplicate(next)
                | ReplicaLogDecision::EpochAdvanced(next)
                | ReplicaLogDecision::SealedInstalled(next),
            ) => {
                assert!(
                    next.max_seen_epoch >= repl_state.max_seen_epoch,
                    "max_seen_epoch must never decrease"
                );
                repl_state = next;
            }
            Err(_) => {}
        }

        // 2. partition_lease_step: monotonic epoch and WaitLeaseExpiryOnFailover.
        let candidate = u64::from((b1 % 4) + 1);
        let is_replica = (b2 & 1) == 1;
        let now_ms = u64::from(b2) * 50;
        let lease_duration_ms = u64::from(b3 % 8) * 100;
        let lease_ev = match (b0 >> 1) % 4 {
            0 => PartitionLeaseEvent::Acquire {
                candidate,
                is_replica,
                now_ms,
                lease_duration_ms,
            },
            1 => PartitionLeaseEvent::Renew {
                leader: candidate,
                epoch: lease_state.epoch.saturating_sub(u64::from(b3 & 1)),
                now_ms,
                lease_duration_ms,
            },
            2 => PartitionLeaseEvent::Release {
                leader: candidate,
                epoch: lease_state.epoch,
            },
            _ => PartitionLeaseEvent::Transfer {
                from_leader: lease_state.leader.unwrap_or(candidate),
                from_epoch: lease_state.epoch,
                to_leader: candidate,
                to_is_replica: is_replica,
                now_ms,
                lease_duration_ms,
            },
        };
        let lease_res = partition_lease_step(lease_state, lease_ev);
        if let PartitionLeaseEvent::Acquire {
            is_replica: true,
            now_ms: t,
            lease_duration_ms: d,
            ..
        } = lease_ev
        {
            if d > 0 && lease_state.leader.is_some() && t < lease_state.lease_expires_ms {
                assert_eq!(
                    lease_res,
                    Err(LEASE_ACTIVE),
                    "partition_lease_step must refuse Acquire before lease expiry"
                );
            }
        }
        match lease_res {
            Ok(next) => {
                assert!(
                    next.epoch >= lease_state.epoch,
                    "partition lease epoch must be monotonic"
                );
                if matches!(
                    lease_ev,
                    PartitionLeaseEvent::Acquire { .. } | PartitionLeaseEvent::Transfer { .. }
                ) {
                    assert_eq!(next.epoch, lease_state.epoch + 1);
                }
                lease_state = next;
            }
            Err(_) => {}
        }

        // 3. rebalance_move_step: never cut over before CaughtUp; terminal states stay terminal.
        let reb_ev = match (b0 >> 3) % 4 {
            0 => RebalanceMoveEvent::StartCatchUp,
            1 => RebalanceMoveEvent::CatchUpVerified,
            2 => RebalanceMoveEvent::CommitCutover,
            _ => RebalanceMoveEvent::Abort,
        };
        let reb_res = rebalance_move_step(reb_phase, reb_ev);
        if matches!(
            (reb_phase, reb_ev),
            (
                RebalanceMovePhase::Planned | RebalanceMovePhase::CatchingUp,
                RebalanceMoveEvent::CommitCutover
            )
        ) {
            assert_eq!(reb_res, Err(REBALANCE_NOT_CAUGHT_UP));
        }
        if matches!(
            reb_phase,
            RebalanceMovePhase::Committed | RebalanceMovePhase::Aborted
        ) {
            assert_eq!(reb_res, Err(REBALANCE_TERMINAL));
        }
        if let Ok(next_phase) = reb_res {
            reb_phase = next_phase;
        }
    }
}

/// Oracle for `clock_checkpoint` (ClockGuard JSON checkpoint + clock_guard_step FSM):
/// - Arbitrary JSON never panics `serde_json::from_slice::<ClockCheckpoint>` or `clock_guard_step`.
/// - Valid checkpoints round-trip through JSON serialization identically.
pub fn check_clock_checkpoint(data: &[u8]) {
    use s3_server::clock::{ClockCheckpoint, CLOCK_CHECKPOINT_VERSION};
    use s3_server::fsm::{clock_guard_step, ClockGuardEvent, ClockGuardState, CLOCK_JUMP_THRESHOLD_NS};

    if let Ok(cp) = serde_json::from_slice::<ClockCheckpoint>(data) {
        if let Ok(re) = serde_json::to_vec(&cp) {
            let decoded: ClockCheckpoint =
                serde_json::from_slice(&re).expect("serialized ClockCheckpoint must decode back");
            assert_eq!(decoded, cp);
        }
        let _ = cp.version == CLOCK_CHECKPOINT_VERSION;
    }

    let mut state = ClockGuardState::Normal;
    for chunk in data.chunks_exact(16) {
        let wall_delta_ns = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
        let mono_delta_ns = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
        let next = clock_guard_step(
            state,
            ClockGuardEvent::Sample {
                wall_delta_ns,
                mono_delta_ns,
            },
        );
        let exceeds = wall_delta_ns.saturating_sub(mono_delta_ns) > CLOCK_JUMP_THRESHOLD_NS;
        assert_eq!(
            next,
            if exceeds {
                ClockGuardState::Frozen
            } else {
                ClockGuardState::Normal
            }
        );
        state = next;
    }
    assert_eq!(clock_guard_step(state, ClockGuardEvent::Reset), ClockGuardState::Normal);
}

pub fn fuzz_clock_checkpoint(data: &[u8]) {
    check_clock_checkpoint(data);
}

/// Oracle for `bucket_logging_xml` (BucketLoggingStatus XML parser & canonical formatter):
/// - Arbitrary bytes never panic `parse_bucket_logging_status`.
/// - Every valid parsed `LoggingEnabled` round-trips identically through `bucket_logging_status_xml`.
pub fn check_bucket_logging_xml(data: &[u8]) {
    use s3_server::bucket_logging::{bucket_logging_status_xml, parse_bucket_logging_status};

    let text = String::from_utf8_lossy(data);
    if let Ok(parsed) = parse_bucket_logging_status(&text) {
        let canonical = bucket_logging_status_xml(parsed.as_ref());
        let reparsed = parse_bucket_logging_status(&canonical)
            .expect("canonical BucketLoggingStatus XML must re-parse");
        assert_eq!(reparsed, parsed);
    }
}

pub fn fuzz_bucket_logging_xml(data: &[u8]) {
    check_bucket_logging_xml(data);
}

fn ref_md5_via_crate(data: &[u8]) -> [u8; 16] {
    let mut d = s3_server::digest::StreamingDigest::new_md5_only();
    d.update(data);
    d.finalize().3
}

/// Differential oracle for `simd_md5` (#490):
/// - Partitions arbitrary fuzzer bytes into 1..=20 mixed-length slices (covering 1L, partial/full
///   4L/8L/16L waves, dynamic lane refilling, empty slices, and unaligned sub-slices).
/// - Asserts bit-exact equality against `md-5` (`StreamingDigest::new_md5_only`) for
///   `hash_batch_slices` (forward and reversed order) and every `SimdBackend` variant
///   (verifying both all supported host ISA kernels and safe fallback on unsupported ISAs).
pub fn check_simd_md5(data: &[u8]) {
    use s3_server::simd_md5::{hash_batch_slices, hash_batch_with_backend, SimdBackend};

    let all_backends = [
        SimdBackend::Scalar,
        SimdBackend::Sse2,
        SimdBackend::Avx2,
        SimdBackend::Avx512Vl4,
        SimdBackend::Avx512Vl8,
        SimdBackend::Avx512F16,
        SimdBackend::Neon,
    ];

    if data.is_empty() {
        let slices: [&[u8]; 1] = [b""];
        let expected = [ref_md5_via_crate(b"")];
        assert_eq!(hash_batch_slices(&slices), expected);
        for backend in all_backends {
            assert_eq!(hash_batch_with_backend(&slices, backend), expected);
        }
        return;
    }

    // First byte selects 1..=20 lanes; subsequent bytes encode per-lane lengths (including
    // explicit 0-byte lanes and MD5 55/56/63/64-byte padding boundary lengths when space permits).
    let lane_count = (data[0] as usize % 20) + 1;
    let body = &data[1..];
    let header_len = lane_count.min(body.len());
    let (len_bytes, payload) = body.split_at(header_len);

    let mut slices: Vec<&[u8]> = Vec::with_capacity(lane_count + 1);
    let mut cursor = 0usize;
    for i in 0..lane_count {
        let b = len_bytes.get(i).copied().unwrap_or(0) as usize;
        let rem = payload.len().saturating_sub(cursor);
        let slice_len = if rem == 0 {
            0
        } else if i + 1 == lane_count {
            // Final lane absorbs remaining bytes so long multi-block inputs are always exercised.
            rem
        } else {
            match b {
                0 => 0,
                1 => 55.min(rem),
                2 => 56.min(rem),
                3 => 63.min(rem),
                4 => 64.min(rem),
                5 => 65.min(rem),
                6 => 119.min(rem),
                7 => 120.min(rem),
                8 => 128.min(rem),
                other => {
                    // Mix short (< 256B) and scaled multi-block lengths.
                    let raw = if other & 1 == 0 { other } else { other * 4 };
                    raw.min(rem)
                }
            }
        };
        slices.push(&payload[cursor..cursor + slice_len]);
        cursor += slice_len;
    }
    // Also include the full raw input slice so single-buffer boundaries and unaligned offsets
    // are always checked alongside the mixed-length batch.
    slices.push(data);

    let expected: Vec<[u8; 16]> = slices.iter().map(|s| ref_md5_via_crate(s)).collect();
    assert_eq!(
        hash_batch_slices(&slices),
        expected,
        "hash_batch_slices diverged from md-5 (lanes={})",
        slices.len()
    );

    for backend in all_backends {
        let got = hash_batch_with_backend(&slices, backend);
        assert_eq!(
            got, expected,
            "hash_batch_with_backend({:?}) diverged from md-5 (lanes={})",
            backend,
            slices.len()
        );
    }

    // Reversed lane order stresses slot-0 early retirement vs tail-slot retirement.
    let mut rev_slices = slices;
    rev_slices.reverse();
    let mut rev_expected = expected;
    rev_expected.reverse();
    assert_eq!(
        hash_batch_slices(&rev_slices),
        rev_expected,
        "reversed hash_batch_slices diverged from md-5"
    );
}

pub fn fuzz_simd_md5(data: &[u8]) {
    check_simd_md5(data);
}

fn format_iso8601_epoch_check(epoch: u64) -> Option<String> {
    let days = (epoch / 86_400) as i64;
    let rem = epoch % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    if !(1970..=9999).contains(&y) {
        return None;
    }
    Some(format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        y,
        m,
        d,
        rem / 3600,
        (rem / 60) % 60,
        rem % 60
    ))
}

/// Oracle for `iso8601`.
pub fn check_iso8601(data: &[u8]) {
    use s3_server::{format_iso8601_basic, parse_iso8601_epoch, sigv4_time_from_http_date};
    let s = String::from_utf8_lossy(data);
    if let Some(epoch) = parse_iso8601_epoch(&s) {
        let formatted = format_iso8601_epoch_check(epoch).expect("accepted epoch must be in 1970..=9999");
        assert_eq!(formatted, s, "canonical round-trip mismatch");
        assert_eq!(parse_iso8601_epoch(&formatted), Some(epoch));
    }
    if let Some((iso, epoch)) = sigv4_time_from_http_date(&s) {
        assert_eq!(parse_iso8601_epoch(&iso), Some(epoch), "Date header {:?} gave {}", s, iso);
        assert_eq!(format_iso8601_basic(epoch).as_deref(), Some(iso.as_str()));
    }
    if data.len() >= 8 {
        let epoch = u64::from_le_bytes(data[..8].try_into().unwrap()) % 253_402_300_800;
        let formatted = format_iso8601_epoch_check(epoch).unwrap();
        assert_eq!(parse_iso8601_epoch(&formatted), Some(epoch));
        assert_eq!(format_iso8601_basic(epoch), Some(formatted));
    }
}

/// Oracle for `lifecycle_config_xml`.
pub fn check_lifecycle_config_xml(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Ok(cfg) = s3_server::lifecycle_config::parse_lifecycle_config_xml(&text) {
        let xml = s3_server::lifecycle_config::lifecycle_config_xml(&cfg);
        let again = s3_server::lifecycle_config::parse_lifecycle_config_xml(&xml)
            .expect("our own output parses");
        assert_eq!(cfg, again);
    }
}

/// Oracle for `lifecycle_xml`.
pub fn check_lifecycle_xml(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Ok(rules) = s3_server::parse_lifecycle_xml(&text) {
        let xml = s3_server::lifecycle_config_xml(&rules);
        let again = s3_server::parse_lifecycle_xml(&xml).expect("our own output parses");
        assert_eq!(format!("{:?}", rules), format!("{:?}", again));
    }
}

/// Oracle for `object_lock_xml`.
pub fn check_object_lock_xml(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    if let Ok(cfg) = s3_server::object_lock::parse_lock_configuration(&text) {
        let xml = s3_server::object_lock::lock_configuration_xml(&cfg);
        let again = s3_server::object_lock::parse_lock_configuration(&xml)
            .expect("serialized lock configuration parses");
        assert_eq!(cfg, again);
    }
    if let Ok(ret) = s3_server::object_lock::parse_retention(&text) {
        let xml = s3_server::object_lock::retention_xml(&ret);
        let again = s3_server::object_lock::parse_retention(&xml)
            .expect("serialized retention parses");
        assert_eq!(ret, again);
    }
    if let Ok(hold) = s3_server::object_lock::parse_legal_hold(&text) {
        let xml = s3_server::object_lock::legal_hold_xml(hold);
        let again = s3_server::object_lock::parse_legal_hold(&xml)
            .expect("serialized legal hold parses");
        assert_eq!(hold, again);
    }
}

/// Oracle for `parse_size`.
pub fn check_parse_size(data: &[u8]) {
    use s3_server::memory::parse_size;
    let s = String::from_utf8_lossy(data);
    if let Some(bytes) = parse_size(&s) {
        assert_eq!(parse_size(&bytes.to_string()), Some(bytes));
        assert_eq!(parse_size(&format!("{}B", bytes)), Some(bytes));
    }
    if data.len() >= 8 {
        let n = u64::from_le_bytes(data[..8].try_into().unwrap());
        assert_eq!(parse_size(&n.to_string()), Some(n));
        for (suffix, shift) in [
            ("K", 10u32),
            ("KiB", 10),
            ("M", 20),
            ("MiB", 20),
            ("G", 30),
            ("GiB", 30),
            ("T", 40),
            ("TiB", 40),
        ] {
            if let Some(expected) = n.checked_mul(1u64 << shift) {
                assert_eq!(parse_size(&format!("{}{}", n, suffix)), Some(expected));
            }
        }
    }
}

/// Oracle for `post_policy` (#119).
pub fn check_post_policy(data: &[u8]) {
    use s3_server::post_object::{
        check_policy, check_size, object_key, parse_expiration, parse_policy, read_signature, success, tagging_header,
        Condition, FormFields,
    };
    let text = String::from_utf8_lossy(data);
    let _ = parse_expiration(&text);
    let _ = tagging_header(&text);
    let _ = parse_policy(&text);
    let b64 = s3_server::bucket_config::base64_encode(data);
    if let Ok(p) = parse_policy(&b64) {
        for c in &p.conditions {
            if let Condition::ContentLengthRange { min, max } = c {
                assert!(min <= max);
            }
        }
        let fields = FormFields {
            fields: text
                .lines()
                .filter_map(|l| l.split_once('='))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        let key = object_key(&fields, Some("f.txt")).unwrap_or_default();
        let _ = check_policy(&p, &fields, "bucket", &key, 1_800_000_000);
        let _ = check_size(Some(&p), data.len() as u64);
        let _ = read_signature(&fields);
        let _ = success(&fields, "bucket", &key, "\"etag\"");
    }
}

/// Oracle for `range` (#155).
pub fn check_range(data: &[u8]) {
    if data.len() < 9 {
        return;
    }
    let raw_size = u64::from_le_bytes(data[..8].try_into().unwrap());
    let size = if data[8] & 1 == 0 {
        raw_size % (1 << 40)
    } else {
        s3_server::VERIFY_WHILE_SENDING_MIN + 1 + (raw_size % (1 << 34))
    };
    let header = String::from_utf8_lossy(&data[9..]);
    if let Ok(Some(r)) = s3_server::parse_range_header(&header, size) {
        assert!(r.start <= r.end && r.end < size, "{:?} for size {}", r, size);
        let len = r.end - r.start + 1;
        assert!(len >= 1 && r.start + len <= size);
    }
}

/// Oracle for `request_xml` (#194, #195).
pub fn check_request_xml(data: &[u8]) {
    use s3_server::request_xml::{
        parse_complete_multipart, parse_delete_objects, parse_versioning, DeleteRequest,
    };
    fn serialize_delete_objects(req: &DeleteRequest) -> String {
        let mut out = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n",
        );
        if req.quiet {
            out.push_str("  <Quiet>true</Quiet>\n");
        }
        for obj in &req.objects {
            out.push_str("  <Object>\n");
            out.push_str(&format!("    <Key>{}</Key>\n", s3_server::xml_escape_exact(&obj.key)));
            if let Some(vid) = &obj.version_id {
                out.push_str(&format!("    <VersionId>{}</VersionId>\n", s3_server::xml_escape_exact(vid)));
            }
            if let Some(etag) = &obj.etag {
                out.push_str(&format!("    <ETag>{}</ETag>\n", s3_server::xml_escape_exact(etag)));
            }
            if let Some(lmt) = obj.last_modified_secs {
                out.push_str(&format!(
                    "    <LastModifiedTime>{}</LastModifiedTime>\n",
                    s3_server::precondition::format_http_date(lmt)
                ));
            }
            if let Some(sz) = obj.size {
                out.push_str(&format!("    <Size>{sz}</Size>\n"));
            }
            out.push_str("  </Object>\n");
        }
        out.push_str("</Delete>");
        out
    }

    let text = String::from_utf8_lossy(data);
    if let Ok(req) = parse_delete_objects(&text) {
        let xml = serialize_delete_objects(&req);
        let again = parse_delete_objects(&xml).expect("our own DeleteObjects output parses");
        assert_eq!(req, again);
    }
    let _ = parse_versioning(&text);
    let _ = parse_complete_multipart(&text);
}

/// Oracle for `s3_target`.
pub fn check_s3_target(data: &[u8]) {
    fn is_valid_s3_bucket(b: &str) -> bool {
        let bytes = b.as_bytes();
        if bytes.len() < 3 || bytes.len() > 63 {
            return false;
        }
        let is_alnum = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
        if !is_alnum(bytes[0]) || !is_alnum(bytes[bytes.len() - 1]) {
            return false;
        }
        bytes.iter().all(|&c| is_alnum(c) || c == b'-')
    }

    fn percent_encode_key(key: &str) -> String {
        let mut out = String::with_capacity(key.len());
        for &b in key.as_bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
                out.push(b as char);
            } else {
                out.push_str(&format!("%{:02X}", b));
            }
        }
        out
    }

    let text = String::from_utf8_lossy(data);
    let mut parts = text.splitn(2, '\n');
    let uri = parts.next().unwrap_or("");
    let host = parts.next();

    match parse_s3_target(uri, host) {
        ParsedTarget::Service => {}
        ParsedTarget::Bucket { bucket } => {
            assert!(!bucket.is_empty(), "empty bucket for {:?} {:?}", uri, host);
            assert!(!bucket.contains('/'), "slash in bucket {:?} for {:?} {:?}", bucket, uri, host);
        }
        ParsedTarget::Object { bucket, .. } => {
            assert!(!bucket.is_empty(), "empty bucket for {:?} {:?}", uri, host);
            assert!(!bucket.contains('/'), "slash in bucket {:?} for {:?} {:?}", bucket, uri, host);
        }
    }

    if data.len() < 4 {
        return;
    }
    let blen = 3 + (data[0] as usize % 61);
    if data.len() <= 1 + blen {
        return;
    }
    let mut bucket = String::with_capacity(blen);
    for (i, &b) in data[1..1 + blen].iter().enumerate() {
        let alphabet: &[u8] = if i == 0 || i + 1 == blen {
            b"abcdefghijklmnopqrstuvwxyz0123456789"
        } else {
            b"abcdefghijklmnopqrstuvwxyz0123456789-"
        };
        bucket.push(alphabet[b as usize % alphabet.len()] as char);
    }
    assert!(is_valid_s3_bucket(&bucket));

    let key = String::from_utf8_lossy(&data[1 + blen..]).into_owned();
    let encoded_key = percent_encode_key(&key);

    assert_eq!(
        parse_s3_target(&format!("/{}", bucket), None),
        ParsedTarget::Bucket { bucket: bucket.clone() }
    );
    assert_eq!(
        parse_s3_target(&format!("/{}/{}", bucket, encoded_key), None),
        ParsedTarget::Object { bucket: bucket.clone(), key: key.clone() }
    );

    let vhost = format!("{}.s3.amazonaws.com", bucket);
    assert_eq!(
        parse_s3_target("/", Some(&vhost)),
        ParsedTarget::Bucket { bucket: bucket.clone() }
    );
    let vhost_key = key.trim_start_matches('/');
    if !vhost_key.is_empty() {
        assert_eq!(
            parse_s3_target(&format!("/{}", encoded_key), Some(&vhost)),
            ParsedTarget::Object { bucket, key: vhost_key.to_string() }
        );
    }
}

/// Oracle for `sigv4`.
pub fn check_sigv4(data: &[u8]) {
    use s3_server::{authenticate, AuthConfig, SigV4KeyCache};
    let text = String::from_utf8_lossy(data);
    let mut parts = text.splitn(4, '\n');
    let auth = parts.next().unwrap_or("");
    let date = parts.next().unwrap_or("");
    let query = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("/");
    let mut h = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(auth) {
        h.insert("authorization", v);
    }
    if let Ok(v) = HeaderValue::from_str(date) {
        h.insert("x-amz-date", v);
    }
    h.insert("host", HeaderValue::from_static("localhost"));
    let cfg = AuthConfig {
        credentials: Some(("AKIAFUZZ".into(), "fuzz-secret".into())),
        allow_anonymous: false,
    };
    let r = authenticate(&cfg, &SigV4KeyCache::new(), "GET", path, query, &h, 1_794_441_600);
    if auth.contains("Signature=") || query.contains("X-Amz-Signature") {
        assert!(r.is_err(), "accepted a made-up signature: {:?} {:?}", auth, query);
    }
}

/// Oracle for `tagging_xml`.
pub fn check_tagging_xml(data: &[u8]) {
    let text = String::from_utf8_lossy(data);
    for scope in [s3_server::tagging::Scope::Object, s3_server::tagging::Scope::Bucket] {
        if let Ok(set) = s3_server::tagging::parse_tagging_xml(&text, scope) {
            let xml = s3_server::tagging::tagging_xml(&set);
            let again = s3_server::tagging::parse_tagging_xml(&xml, scope)
                .expect("our own output parses");
            assert_eq!(set, again);
        }
    }
    let _ = s3_server::tagging::parse_tagging_header(&text);
}

/// Oracle for `traceparent`.
pub fn check_traceparent(data: &[u8]) {
    use s3_server::trace::parse_traceparent;
    fn is_lower_hex(b: &[u8]) -> bool {
        b.iter().all(|&c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
    }
    fn is_valid_w3c_traceparent(v: &str) -> bool {
        let b = v.trim().as_bytes();
        if b.len() != 55 || b[2] != b'-' || b[35] != b'-' || b[52] != b'-' {
            return false;
        }
        let version = &b[0..2];
        let trace_id = &b[3..35];
        let parent_id = &b[36..52];
        let flags = &b[53..55];
        is_lower_hex(version)
            && version != b"ff"
            && is_lower_hex(trace_id)
            && trace_id.iter().any(|&c| c != b'0')
            && is_lower_hex(parent_id)
            && parent_id.iter().any(|&c| c != b'0')
            && is_lower_hex(flags)
    }
    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{:02x}", x)).collect()
    }

    let s = String::from_utf8_lossy(data);
    let res = parse_traceparent(&s);
    assert_eq!(
        res.is_some(),
        is_valid_w3c_traceparent(&s),
        "W3C traceparent grammar mismatch on {:?}",
        s
    );
    if let Some((t, p)) = res {
        let canonical = format!("00-{}-{}-01", hex(&t), hex(&p));
        assert_eq!(parse_traceparent(&canonical), Some((t, p)));
    }
}

/// Oracle for `version_id`.
pub fn check_version_id(data: &[u8]) {
    use s3_server::versions::{id_string, parse_id, Version};
    let s = String::from_utf8_lossy(data);
    if let Some(id) = parse_id(&s) {
        let formatted = id_string(id);
        assert_eq!(parse_id(&formatted), Some(id));
        assert!(formatted.eq_ignore_ascii_case(&s), "{} vs {:?}", formatted, s);
    }

    if data.len() >= 8 {
        let id = u64::from_le_bytes(data[..8].try_into().unwrap());
        let v = Version {
            ts: id,
            modified: id,
            null: id == 0,
            marker: false,
            vol_offset: 0,
            size: 0,
            etag_hi: 0,
            etag_lo: 0,
            part_count: 0,
            flags: 0,
        };
        let formatted = v.id_string();
        assert_eq!(formatted, id_string(id));
        assert_eq!(parse_id(&formatted), Some(id));
    }
}

/// Deterministic 80% structure-guided / 20% raw-unguided fuzz routing and synthesizers (#588).
pub mod guided {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum FuzzMode {
        Guided,
        Unguided,
    }

    /// Routes 80% of selector bytes (`tag % 5 != 0`) to structure-aware synthesis and
    /// 20% (`tag % 5 == 0`) to raw unguided bytes.
    pub const fn fuzz_mode_for_tag(tag: u8) -> FuzzMode {
        if tag % 5 == 0 {
            FuzzMode::Unguided
        } else {
            FuzzMode::Guided
        }
    }

    /// Splits a libFuzzer byte slice into its routing mode and remaining payload bytes.
    pub fn route_fuzz_input(data: &[u8]) -> (FuzzMode, &[u8]) {
        let Some((&tag, rest)) = data.split_first() else {
            return (FuzzMode::Unguided, data);
        };
        (fuzz_mode_for_tag(tag), rest)
    }

    /// Runs `oracle` on either a structure-synthesized payload (80%) or raw bytes (20%).
    pub fn run_routed(data: &[u8], synth: fn(&[u8]) -> Vec<u8>, oracle: fn(&[u8])) {
        match route_fuzz_input(data) {
            (FuzzMode::Guided, rest) => {
                let structured = synth(rest);
                oracle(&structured);
            }
            (FuzzMode::Unguided, rest) => oracle(rest),
        }
    }

    struct ByteGen<'a> {
        data: &'a [u8],
        pos: usize,
        state: u64,
    }

    impl<'a> ByteGen<'a> {
        fn new(data: &'a [u8]) -> Self {
            Self {
                data,
                pos: 0,
                state: 0x9E37_79B9_7F4A_7C15 ^ (data.len() as u64),
            }
        }

        fn u8(&mut self) -> u8 {
            if self.pos < self.data.len() {
                let b = self.data[self.pos];
                self.pos += 1;
                self.state = self.state.wrapping_mul(6364136223846793005).wrapping_add(u64::from(b) | 1);
                b
            } else {
                self.state = self.state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (self.state >> 32) as u8
            }
        }

        fn u16(&mut self) -> u16 {
            u16::from_le_bytes([self.u8(), self.u8()])
        }

        fn u64(&mut self) -> u64 {
            let mut b = [0u8; 8];
            for s in &mut b {
                *s = self.u8();
            }
            u64::from_le_bytes(b)
        }

        fn bool(&mut self) -> bool {
            (self.u8() & 1) != 0
        }

        fn below(&mut self, n: usize) -> usize {
            if n == 0 {
                0
            } else {
                (self.u16() as usize) % n
            }
        }

        fn pick<'t, T: Copy>(&mut self, items: &'t [T]) -> T {
            items[self.below(items.len())]
        }

        fn ascii_ident(&mut self, min_len: usize, max_len: usize) -> String {
            const ALPH: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-_";
            let len = min_len + self.below((max_len - min_len).max(1));
            let mut out = String::with_capacity(len);
            for i in 0..len {
                let b = self.u8();
                let pool = if i == 0 || i + 1 == len { &ALPH[..36] } else { ALPH };
                out.push(pool[b as usize % pool.len()] as char);
            }
            out
        }

        fn hex_bytes(&mut self, n: usize) -> String {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut s = String::with_capacity(n * 2);
            for _ in 0..n {
                let b = self.u8();
                s.push(HEX[(b >> 4) as usize] as char);
                s.push(HEX[(b & 0x0f) as usize] as char);
            }
            s
        }

        fn raw_vec(&mut self, len: usize) -> Vec<u8> {
            (0..len).map(|_| self.u8()).collect()
        }
    }

    fn maybe_mutate(seed: &[u8], out: &mut Vec<u8>, g: &mut ByteGen<'_>) {
        // 1-in-8 near-valid perturbation when byte 0 indicates mutation testing (never on normal 0..7 seeds).
        if !out.is_empty() && seed.first().copied().unwrap_or(0) % 8 == 7 {
            let idx = g.below(out.len());
            out[idx] ^= g.u8().max(1);
        }
    }

    pub fn synth_acl_xml(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let s = match g.u8() % 3 {
            0 => {
                let owner = g.ascii_ident(3, 12);
                let grantee = if g.bool() {
                    format!(
                        "<Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\"><ID>{}</ID></Grantee>",
                        owner
                    )
                } else {
                    let uri = if g.bool() {
                        "http://acs.amazonaws.com/groups/global/AllUsers"
                    } else {
                        "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"
                    };
                    format!(
                        "<Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"Group\"><URI>{}</URI></Grantee>",
                        uri
                    )
                };
                let perm = g.pick(&["FULL_CONTROL", "READ", "WRITE", "READ_ACP", "WRITE_ACP"]);
                format!(
                    "<AccessControlPolicy><Owner><ID>{}</ID></Owner><AccessControlList><Grant>{}<Permission>{}</Permission></Grant></AccessControlList></AccessControlPolicy>",
                    owner, grantee, perm
                )
            }
            1 => {
                let own = g.pick(&["BucketOwnerEnforced", "BucketOwnerPreferred", "ObjectWriter"]);
                format!("<OwnershipControls><Rule><ObjectOwnership>{}</ObjectOwnership></Rule></OwnershipControls>", own)
            }
            _ => format!(
                "<PublicAccessBlockConfiguration><BlockPublicAcls>{}</BlockPublicAcls><IgnorePublicAcls>{}</IgnorePublicAcls><BlockPublicPolicy>{}</BlockPublicPolicy><RestrictPublicBuckets>{}</RestrictPublicBuckets></PublicAccessBlockConfiguration>",
                g.bool(), g.bool(), g.bool(), g.bool()
            ),
        };
        let mut out = s.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_attrs_block(seed: &[u8]) -> Vec<u8> {
        use s3_server::attrs::{encode_attr_update, Attrs};
        let mut g = ByteGen::new(seed);
        let mut a = Attrs::new();
        let count = 1 + g.below(5);
        for i in 0..count {
            let vlen = 1 + g.below(12);
            let val = g.raw_vec(vlen);
            a.set(((i as u16) + 1) * 2, &val);
        }
        let mut out = if g.bool() {
            let vid = g.u64();
            encode_attr_update(vid, &a).unwrap_or_else(|_| a.encode().unwrap())
        } else {
            a.encode().unwrap_or_default()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_attrs_values(seed: &[u8]) -> Vec<u8> {
        use s3_server::attrs::{encode_tags, Attrs, TAG_CHECKSUM, TAG_PART_SIZES, TAG_USER_META};
        let mut g = ByteGen::new(seed);
        let sel = g.u8() % 4;
        let mut out = vec![sel];
        match sel {
            0 => {
                use s3_server::tagging::{Tag, TagSet};
                let mut pairs = Vec::new();
                for _ in 0..(1 + g.below(3)) {
                    pairs.push((g.ascii_ident(2, 8), g.ascii_ident(2, 8)));
                }
                pairs.sort();
                pairs.dedup_by(|a, b| a.0 == b.0);
                let tags = pairs.into_iter().map(|(k, v)| Tag::new(k, v)).collect();
                out.extend_from_slice(&encode_tags(&TagSet::new(tags)));
            }
            1 => {
                let mut a = Attrs::new();
                let sizes: Vec<u64> = (0..(1 + g.below(4))).map(|_| 4096 + (g.u16() as u64)).collect();
                a.set_part_sizes(&sizes);
                out.extend_from_slice(a.get(TAG_PART_SIZES).unwrap_or(&[]));
            }
            2 => {
                let mut a = Attrs::new();
                let pairs = [(g.ascii_ident(2, 6), g.ascii_ident(2, 6))];
                a.set_user_meta(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())));
                out.extend_from_slice(a.get(TAG_USER_META).unwrap_or(&[]));
            }
            _ => {
                let mut a = Attrs::new();
                let digest = g.raw_vec(8);
                let val_b64 = base64_encode(&digest);
                a.set_checksum(ChecksumAlgorithm::Crc64Nvme, "FULL_OBJECT", &val_b64);
                out.extend_from_slice(a.get(TAG_CHECKSUM).unwrap_or(&[]));
            }
        }
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_authz(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = g.raw_vec(40);
        // Ensure realistic ACL grant lengths in byte[11] and byte[12+...].
        if out.len() >= 12 {
            out[2] = 1; // has_bucket
            out[3] = u8::from(g.bool());
        }
        out
    }

    pub fn synth_aws_chunked(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = Vec::new();
        let n_chunks = 1 + g.below(3);
        for _ in 0..n_chunks {
            let clen = 1 + g.below(24);
            let chunk = g.raw_vec(clen);
            out.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
            out.extend_from_slice(&chunk);
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"0\r\n\r\n");
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_bucket_policy(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let effect = if g.bool() { "Allow" } else { "Deny" };
        let action = g.pick(&["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]);
        let res = if action == "s3:ListBucket" {
            "arn:aws:s3:::fuzz-bkt"
        } else {
            "arn:aws:s3:::fuzz-bkt/*"
        };
        let principal = if g.bool() {
            "\"*\"".to_string()
        } else {
            "{\"AWS\":\"arn:aws:iam::acct-a:root\"}".to_string()
        };
        let json = format!(
            "{{\"Version\":\"2012-10-17\",\"Statement\":[{{\"Effect\":\"{}\",\"Principal\":{},\"Action\":\"{}\",\"Resource\":\"{}\"}}]}}",
            effect, principal, action, res
        );
        let mut out = json.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_iam_config(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let n_users = 1 + g.below(2);
        let mut toml = String::new();
        for idx in 0..n_users {
            let name = if idx == 0 { "alice" } else { "bob" };
            let ak = if idx == 0 { "AKFUZZ1" } else { "AKFUZZ2" };
            let sk = if idx == 0 { "SKFUZZ1SECRET" } else { "SKFUZZ2SECRET" };
            let effect1 = if g.bool() { "Allow" } else { "Deny" };
            let act1 = g.pick(&["s3:*", "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]);
            let res1 = g.pick(&["*", "arn:aws:s3:::fuzz-bkt", "arn:aws:s3:::fuzz-bkt/*", "arn:aws:s3:::fuzz-bkt/public/*"]);
            let policy = if g.bool() {
                format!(
                    r#"{{"Statement":[{{"Effect":"{}","Action":"{}","Resource":"{}"}}]}}"#,
                    effect1, act1, res1
                )
            } else {
                let effect2 = if g.bool() { "Deny" } else { "Allow" };
                let act2 = g.pick(&["s3:GetObject", "s3:DeleteObject"]);
                let res2 = g.pick(&["arn:aws:s3:::fuzz-bkt/secret/*", "arn:aws:s3:::fuzz-bkt/*"]);
                format!(
                    r#"{{"Statement":[{{"Effect":"{}","Action":["{}"],"Resource":["{}"]}},{{"Effect":"{}","Action":"{}","Resource":"{}"}}]}}"#,
                    effect1, act1, res1, effect2, act2, res2
                )
            };
            toml.push_str(&format!(
                "[[users]]\nname = \"{}\"\naccount = \"acct-{}\"\naccess_key = \"{}\"\nsecret_key = \"{}\"\npolicy = '{}'\n",
                name, idx, ak, sk, policy
            ));
            if g.bool() {
                toml.push_str(&format!(
                    "client_cert_uri = \"spiffe://fuzz.test/ns/app/sa/{}\"\n",
                    name
                ));
            }
            toml.push('\n');
        }
        if g.bool() {
            let comp = if g.bool() { "zstd" } else { "none" };
            toml.push_str(&format!(
                "[[buckets]]\nname = \"fuzz-bkt\"\ncompression = \"{}\"\n",
                comp
            ));
        }
        let mut out = toml.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_update_release(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = match g.below(5) {
            0 => {
                let raw = g.raw_vec(32);
                let hex = s3_server::update::to_lower_hex(&raw);
                let target = g.pick(&[
                    "awanfs-x86_64-unknown-linux-gnu",
                    "awanfs-aarch64-unknown-linux-gnu",
                    "awanfs-x86_64-pc-windows-msvc.exe",
                ]);
                format!("{}  {}\n", hex, target).into_bytes()
            }
            1 => {
                let maj = g.below(10);
                let min = g.below(20);
                let pat = g.below(50);
                if g.bool() {
                    format!("v{}.{}.{}-rc.{}\n", maj, min, pat, 1 + g.below(5)).into_bytes()
                } else {
                    format!("v{}.{}.{}\nv{}.{}.{}\n", maj, min, pat, maj, min, pat + 1).into_bytes()
                }
            }
            2 => {
                let maj = g.below(5);
                let min = g.below(10);
                let pat = g.below(10);
                let loc = if g.bool() {
                    format!("/iskandarnorazli/Awanfs/releases/tag/v{}.{}.{}", maj, min, pat)
                } else {
                    format!("https://github.com/iskandarnorazli/Awanfs/releases/tag/v{}.{}.{}", maj, min, pat)
                };
                format!("https://github.com/iskandarnorazli/Awanfs/releases/latest\n{}", loc).into_bytes()
            }
            3 => {
                let len = if g.bool() { 32 } else { 64 };
                let raw = g.raw_vec(len);
                if g.bool() {
                    s3_server::update::to_lower_hex(&raw).into_bytes()
                } else {
                    base64_encode(&raw).into_bytes()
                }
            }
            _ => {
                let v = format!("v0.{}.{}", 1 + g.below(9), g.below(20));
                if g.bool() {
                    format!("--check\n--version\n{}\n--force\n", v).into_bytes()
                } else {
                    format!("--version={}\n", v).into_bytes()
                }
            }
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_server_config(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = match g.below(4) {
            0 => {
                let id = 1 + g.below(16);
                let ver = g.pick(&["Enabled", "Suspended"]);
                let payload = base64_encode(b"group");
                format!(
                    "+{}:fuzz-bkt-{}:1700000000000000000:owner1:default\n~{}:{}\n={}:durability:{}\n-{}:fuzz-bkt-{}\n",
                    id, id, id, ver, id, payload, id, id
                )
                .into_bytes()
            }
            1 => {
                let k1 = s3_server::update::to_lower_hex(&g.raw_vec(32));
                let k2 = base64_encode(&g.raw_vec(32));
                format!("[keys]\n\"key-1\" = \"{}\"\n\"key-2\" = \"{}\"\n", k1, k2).into_bytes()
            }
            2 => {
                let port = 9000 + g.below(100);
                let dur = g.pick(&["group", "fast", "strict"]);
                let prof = g.pick(&["default", "production"]);
                let timeout = g.pick(&["10s", "20s", "500ms", "2m"]);
                format!(
                    "--port\n{}\n--listen\n127.0.0.1\n--durability\n{}\n--profile\n{}\n--body-idle-timeout\n{}\n--max-connections\n256\n",
                    port, dur, prof, timeout
                )
                .into_bytes()
            }
            _ => g.pick(&["20s", "500ms", "5m", "production", "group", "BucketOwnerEnforced"])
                .as_bytes()
                .to_vec(),
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_tls_load(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = match g.below(3) {
            0 => {
                let c_body = base64_encode(&g.raw_vec(32));
                let k_body = base64_encode(&g.raw_vec(32));
                format!(
                    "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n---\n-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
                    c_body, k_body
                )
                .into_bytes()
            }
            1 => g.pick(&["optional", "required"]).as_bytes().to_vec(),
            _ => {
                let mut der = vec![0x30u8, 0x10];
                der.extend_from_slice(&g.raw_vec(16));
                der
            }
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_cluster_rpc(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let part = g.below(16) as u32;
        let ep = 1 + g.below(8) as u64;
        let seq = 1 + g.below(32) as u64;
        let key = format!("bkt/{}", g.ascii_ident(2, 8));
        let etag = format!("etag-{}", g.u16());
        let mut out = match g.below(8) {
            0 => format!(
                "{{\"frame\":{{\"partition\":{part},\"epoch\":{ep},\"seq\":{seq},\"op\":{{\"Put\":{{\"key\":\"{key}\",\"value\":[1,2,3],\"etag\":\"{etag}\"}}}}}},\"durability\":\"Group\"}}"
            )
            .into_bytes(),
            1 => format!("{{\"partition\":{part},\"epoch\":{ep}}}").into_bytes(),
            2 => format!("{{\"partition\":{part},\"since_seq\":{seq}}}").into_bytes(),
            3 => format!(
                "{{\"partition\":{part},\"state\":{{\"max_seen_epoch\":{ep},\"applied_seq\":{seq},\"log\":[],\"objects\":{{}}}},\"durability\":\"Group\"}}"
            )
            .into_bytes(),
            4 => format!(
                "{{\"request\":{{\"Put\":{{\"bucket\":\"bkt\",\"key\":\"k\",\"value\":[65,66],\"etag\":\"{etag}\",\"durability\":\"Group\"}}}},\"now_ms\":1000,\"hop\":1}}"
            )
            .into_bytes(),
            5 => format!("{{\"partition\":{part},\"now_ms\":1000}}").into_bytes(),
            6 => format!(
                "{{\"AcquireLease\":{{\"partition\":{part},\"candidate\":1,\"now_ms\":1000,\"lease_duration_ms\":3000}}}}"
            )
            .into_bytes(),
            _ => format!(
                "{{\"partition\":{part},\"epoch\":{ep},\"seq\":{seq},\"op\":{{\"Delete\":{{\"key\":\"{key}\"}}}}}}"
            )
            .into_bytes(),
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_checksum_headers(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let use_sha = g.bool();
        let raw = g.raw_vec(if use_sha { 32 } else { 8 });
        let b64 = base64_encode(&raw);
        let mut out = if g.bool() {
            let c1 = base64_encode(&g.raw_vec(8));
            let c2 = base64_encode(&g.raw_vec(32));
            let alg = if use_sha { "SHA256" } else { "CRC64NVME" };
            format!("{}\n{}\n{}", c1, c2, alg).into_bytes()
        } else {
            b64.into_bytes()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_classify(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let method = g.pick(&["GET", "PUT", "POST", "DELETE", "HEAD"]);
        let bkt = if g.bool() { g.ascii_ident(3, 10) } else { String::new() };
        let key = if !bkt.is_empty() && g.bool() {
            format!("dir/{}", g.ascii_ident(2, 8))
        } else {
            String::new()
        };
        let flags = g.pick(&["", "C", "F"]);
        let query = g.pick(&[
            "", "uploads", "list-type=2", "acl", "policy", "lifecycle", "cors", "tagging",
            "versioning", "versions", "object-lock", "delete", "attributes", "encryption",
        ]);
        let mut out = format!("REQ:{}\n{}\n{}\n{}\n{}", method, bkt, key, flags, query).into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_copy_source(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = if g.bool() {
            let bkt = g.ascii_ident(3, 10);
            let key = g.ascii_ident(2, 10);
            if g.bool() {
                format!("/{}/{}?versionId={}", bkt, key, g.ascii_ident(3, 8)).into_bytes()
            } else {
                format!("/{}/{}", bkt, key).into_bytes()
            }
        } else {
            let a = (g.u16() as u64) % 1024;
            let b = a + ((g.u16() as u64) % 1024);
            format!("bytes={}-{}", a, b).into_bytes()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_cors_xml(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let m = g.pick(&["GET", "PUT", "POST", "DELETE", "HEAD"]);
        let origin = format!("https://{}.example.com", g.ascii_ident(2, 8));
        let xml = format!(
            "<CORSConfiguration><CORSRule><AllowedOrigin>{}</AllowedOrigin><AllowedMethod>{}</AllowedMethod><AllowedHeader>*</AllowedHeader><ExposeHeader>ETag</ExposeHeader><MaxAgeSeconds>3600</MaxAgeSeconds></CORSRule></CORSConfiguration>",
            origin, m
        );
        let mut out = xml.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_form_upload(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let chunk_sel = (g.u8() % 32) + 8;
        let field_val = g.ascii_ident(3, 10);
        let body_bytes = g.ascii_ident(4, 16);
        let mut out = vec![chunk_sel];
        out.extend_from_slice(
            format!(
                "--fuzzboundary\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n{}\r\n--fuzzboundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\nContent-Type: application/octet-stream\r\n\r\n{}\r\n--fuzzboundary--\r\n",
                field_val, body_bytes
            )
            .as_bytes(),
        );
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_iso8601(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let epoch = (g.u64() % 2_000_000_000) + 1_000_000_000;
        let mut out = if g.bool() {
            s3_server::format_iso8601_basic(epoch)
                .unwrap_or_else(|| "20261201T000000Z".to_string())
                .into_bytes()
        } else {
            format_http_date(epoch).into_bytes()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_lifecycle_config_xml(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let days = 1 + (g.u16() as u32 % 365);
        let status = if g.bool() { "Enabled" } else { "Disabled" };
        let xml = format!(
            "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Rule><ID>{}</ID><Filter><Prefix>{}/</Prefix></Filter><Status>{}</Status><Expiration><Days>{}</Days></Expiration></Rule></LifecycleConfiguration>",
            g.ascii_ident(2, 8),
            g.ascii_ident(2, 6),
            status,
            days
        );
        let mut out = xml.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_lifecycle_xml(seed: &[u8]) -> Vec<u8> {
        synth_lifecycle_config_xml(seed)
    }

    pub fn synth_list_buckets_query(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mb = 1 + (g.u16() % 1000);
        let mut out = format!(
            "max-buckets={}&prefix={}&continuation-token={}",
            mb,
            g.ascii_ident(1, 6),
            g.hex_bytes(4)
        )
        .into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_list_objects_query(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mk = 1 + (g.u16() % 1000);
        let mut out = format!(
            "list-type=2&prefix={}/&delimiter=/&max-keys={}&encoding-type=url&fetch-owner={}",
            g.ascii_ident(1, 6),
            mk,
            g.bool()
        )
        .into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_meta_segment(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = if g.bool() {
            let mut segs = Vec::new();
            let n = g.below(4);
            let mut seq = 1u64;
            for i in 0..n {
                segs.push(Live {
                    seq,
                    level: (i as u8) % (MAX_LEVEL + 1),
                });
                seq += 1 + (g.u8() as u64 % 5);
            }
            Manifest {
                generation: 1 + (g.u8() as u64),
                replay_from: ReplayFrom {
                    volume_id: 1,
                    offset: 4096,
                },
                next_seq: seq,
                segments: segs,
            }
            .encode()
            .unwrap_or_default()
        } else {
            let entries = vec![SegEntry {
                key: sort_key(1, g.ascii_ident(2, 8).as_bytes()),
                entry: Entry::Row(ObjectMeta {
                    key_hash: g.u64(),
                    bucket_flags: 1 << 32,
                    vol_offset: 4096,
                    size: 128,
                    etag_hi: 1,
                    etag_lo: 2,
                    created_at: 10,
                    key_slice: 0,
                }),
            }];
            let seg = encode_segment(1 + (g.u8() as u64), 100, &entries).unwrap();
            seg[BLOCK..2 * BLOCK].to_vec()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_object_attributes_header(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let a = g.pick(&["ETag", "Checksum", "ObjectParts", "StorageClass", "ObjectSize"]);
        let b = g.pick(&["ETag", "Checksum", "ObjectParts", "StorageClass", "ObjectSize"]);
        let max_parts = 1 + (g.u16() % 1000);
        let mut out = format!(
            "{},{}\nx-amz-max-parts: {}\nx-amz-part-number-marker: {}",
            a,
            b,
            max_parts,
            g.u8() % 20
        )
        .into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_object_lock_xml(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mode = if g.bool() { "GOVERNANCE" } else { "COMPLIANCE" };
        let s = match g.u8() % 3 {
            0 => format!(
                "<ObjectLockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>{}</Mode><Days>{}</Days></DefaultRetention></Rule></ObjectLockConfiguration>",
                mode,
                1 + (g.u8() % 30)
            ),
            1 => format!(
                "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Mode>{}</Mode><RetainUntilDate>2035-01-01T00:00:00Z</RetainUntilDate></Retention>",
                mode
            ),
            _ => format!(
                "<LegalHold xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>{}</Status></LegalHold>",
                if g.bool() { "ON" } else { "OFF" }
            ),
        };
        let mut out = s.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_parse_size(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let n = 1 + (g.u16() as u64 % 512);
        let suf = g.pick(&["B", "K", "KiB", "M", "MiB", "G", "GiB", "T", "TiB"]);
        let mut out = format!("{}{}", n, suf).into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_post_policy(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let json = format!(
            "{{\"expiration\":\"2099-01-01T00:00:00Z\",\"conditions\":[{{\"bucket\":\"fuzz-bkt\"}},[\"starts-with\",\"$key\",\"{}/\"],[\"content-length-range\",1,1048576]]}}",
            g.ascii_ident(2, 8)
        );
        let mut out = json.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_precondition_headers(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = if g.bool() {
            let ts = (g.u64() % 2_000_000_000) + 1_000_000_000;
            format_http_date(ts).into_bytes()
        } else {
            format!("\"{}\", \"{}\"", g.hex_bytes(4), g.hex_bytes(4)).into_bytes()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_range(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let size = (64 * 1024) + (g.u64() % (16 * 1024 * 1024));
        let sel = g.u8();
        let mut out = Vec::with_capacity(32);
        out.extend_from_slice(&size.to_le_bytes());
        out.push(sel);
        let actual_size = if sel & 1 == 0 {
            size % (1 << 40)
        } else {
            s3_server::VERIFY_WHILE_SENDING_MIN + 1 + (size % (1 << 34))
        };
        let start = g.u64() % actual_size;
        let end = (start + (g.u16() as u64 % 4096)).min(actual_size - 1);
        out.extend_from_slice(format!("bytes={}-{}", start, end).as_bytes());
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_raw_s3_key(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let bkt = g.ascii_ident(3, 10);
        let key = format!("{}/{}/file%201", g.ascii_ident(2, 6), g.ascii_ident(2, 6));
        let mut out = format!("/{}/{}", bkt, key).into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_request_xml(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let key = g.ascii_ident(2, 8);
        let xml = match g.u8() % 3 {
            0 => format!(
                "<Delete><Quiet>{}</Quiet><Object><Key>{}</Key></Object></Delete>",
                g.bool(),
                key
            ),
            1 => format!(
                "<VersioningConfiguration><Status>{}</Status></VersioningConfiguration>",
                if g.bool() { "Enabled" } else { "Suspended" }
            ),
            _ => format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"{}\"</ETag></Part></CompleteMultipartUpload>",
                g.hex_bytes(8)
            ),
        };
        let mut out = xml.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_s3_target(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let bkt = g.ascii_ident(3, 12);
        let key = g.ascii_ident(2, 10);
        let mut out = format!("/{}/{}\n{}.s3.amazonaws.com", bkt, key, bkt).into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_sigv4(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let sig = g.hex_bytes(32);
        let path = format!("/{}/{}", g.ascii_ident(3, 8), g.ascii_ident(2, 8));
        let mut out = format!(
            "AWS4-HMAC-SHA256 Credential=AKIAFUZZ/20261201/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={}\n20261201T000000Z\nlist-type=2\n{}",
            sig, path
        )
        .into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_sse_headers(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let raw_key = g.raw_vec(32);
        let b64_key = base64_encode(&raw_key);
        let md5_b64 = base64_encode(&s3_server::compute_md5(&raw_key).3);
        let kms_ctx = format!("{{\"env\":\"{}\"}}", g.ascii_ident(2, 6));
        let mut out = format!(
            "AES256\n{}\n{}\nAES256\ntestkey-1\n{}",
            b64_key, md5_b64, kms_ctx
        )
        .into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_compress(seed: &[u8]) -> Vec<u8> {
        use s3_server::compress;
        let mut g = ByteGen::new(seed);
        let motif_len = 1 + g.below(16);
        let motif = g.raw_vec(motif_len);
        let logical_len = match g.below(4) {
            0 => 4096 + g.below(512),
            1 => compress::BLOCK + 1 + g.below(256),
            _ => 4096 + g.below(2048),
        };
        let mut raw = Vec::with_capacity(logical_len);
        while raw.len() < logical_len {
            raw.extend_from_slice(&motif);
        }
        raw.truncate(logical_len);
        let mut enc = compress::encode(&raw).unwrap_or_else(|| {
            let fallback = vec![b'A'; 4096];
            compress::encode(&fallback).expect("repeating bytes always compress")
        });
        maybe_mutate(seed, &mut enc, &mut g);
        let start = g.u64() % (logical_len as u64 + 64);
        let end = g.u64() % (logical_len as u64 + 64);
        let mut out = Vec::with_capacity(16 + enc.len());
        out.extend_from_slice(&start.to_le_bytes());
        out.extend_from_slice(&end.to_le_bytes());
        out.extend_from_slice(&enc);
        out
    }

    pub fn synth_sse_payload(seed: &[u8]) -> Vec<u8> {
        use s3_server::sse::{encrypt_full, SseDek};
        let mut g = ByteGen::new(seed);
        let dek = SseDek::from_raw([0x42u8; 32]);
        let pt_len = 1 + g.below(128);
        let pt = g.raw_vec(pt_len);
        let (mut ct, _) = encrypt_full(&dek, [1, 2, 3, 4], 0, &pt).unwrap();
        maybe_mutate(seed, &mut ct, &mut g);
        ct
    }

    pub fn synth_tagging_xml(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let xml = format!(
            "<Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><TagSet><Tag><Key>{}</Key><Value>{}</Value></Tag></TagSet></Tagging>",
            g.ascii_ident(2, 8),
            g.ascii_ident(2, 8)
        );
        let mut out = xml.into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_traceparent(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut trace_id = g.hex_bytes(16);
        if trace_id.bytes().all(|b| b == b'0') {
            trace_id.replace_range(0..2, "1a");
        }
        let mut span_id = g.hex_bytes(8);
        if span_id.bytes().all(|b| b == b'0') {
            span_id.replace_range(0..2, "2b");
        }
        let mut out = format!("00-{}-{}-01", trace_id, span_id).into_bytes();
        maybe_mutate(seed, &mut out, &mut g);
        out
    }

    pub fn synth_version_id(seed: &[u8]) -> Vec<u8> {
        let mut g = ByteGen::new(seed);
        let mut out = if g.bool() {
            b"null".to_vec()
        } else {
            let id = g.u64().max(1);
            s3_server::versions::id_string(id).into_bytes()
        };
        maybe_mutate(seed, &mut out, &mut g);
        out
    }
}

macro_rules! routed_fuzz_entry {
    ($fuzz_fn:ident, $synth_fn:ident, $check_fn:ident) => {
        pub fn $fuzz_fn(data: &[u8]) {
            guided::run_routed(data, guided::$synth_fn, $check_fn);
        }
    };
}

routed_fuzz_entry!(fuzz_acl_xml, synth_acl_xml, check_acl_xml);
routed_fuzz_entry!(fuzz_attrs_block, synth_attrs_block, check_attrs_block);
routed_fuzz_entry!(fuzz_attrs_values, synth_attrs_values, check_attrs_values);
routed_fuzz_entry!(fuzz_authz, synth_authz, check_authz);
routed_fuzz_entry!(fuzz_aws_chunked, synth_aws_chunked, check_aws_chunked);
routed_fuzz_entry!(fuzz_bucket_policy, synth_bucket_policy, check_bucket_policy);
routed_fuzz_entry!(fuzz_iam_config, synth_iam_config, check_iam_config);
routed_fuzz_entry!(fuzz_checksum_headers, synth_checksum_headers, check_checksum_headers);
routed_fuzz_entry!(fuzz_classify, synth_classify, check_classify);
routed_fuzz_entry!(fuzz_compress, synth_compress, check_compress);
routed_fuzz_entry!(fuzz_copy_source, synth_copy_source, check_copy_source);
routed_fuzz_entry!(fuzz_cors_xml, synth_cors_xml, check_cors_xml);
routed_fuzz_entry!(fuzz_form_upload, synth_form_upload, check_form_upload);
routed_fuzz_entry!(fuzz_iso8601, synth_iso8601, check_iso8601);
routed_fuzz_entry!(fuzz_lifecycle_config_xml, synth_lifecycle_config_xml, check_lifecycle_config_xml);
routed_fuzz_entry!(fuzz_lifecycle_xml, synth_lifecycle_xml, check_lifecycle_xml);
routed_fuzz_entry!(fuzz_list_buckets_query, synth_list_buckets_query, check_list_buckets_query);
routed_fuzz_entry!(fuzz_list_objects_query, synth_list_objects_query, check_list_objects_query);
routed_fuzz_entry!(fuzz_meta_segment, synth_meta_segment, check_meta_segment);
routed_fuzz_entry!(fuzz_object_attributes_header, synth_object_attributes_header, check_object_attributes_header);
routed_fuzz_entry!(fuzz_object_lock_xml, synth_object_lock_xml, check_object_lock_xml);
routed_fuzz_entry!(fuzz_parse_size, synth_parse_size, check_parse_size);
routed_fuzz_entry!(fuzz_post_policy, synth_post_policy, check_post_policy);
routed_fuzz_entry!(fuzz_precondition_headers, synth_precondition_headers, check_precondition_headers);
routed_fuzz_entry!(fuzz_range, synth_range, check_range);
routed_fuzz_entry!(fuzz_raw_s3_key, synth_raw_s3_key, check_raw_s3_key);
routed_fuzz_entry!(fuzz_request_xml, synth_request_xml, check_request_xml);
routed_fuzz_entry!(fuzz_s3_target, synth_s3_target, check_s3_target);
routed_fuzz_entry!(fuzz_sigv4, synth_sigv4, check_sigv4);
routed_fuzz_entry!(fuzz_sse_headers, synth_sse_headers, check_sse_headers);
routed_fuzz_entry!(fuzz_sse_payload, synth_sse_payload, check_sse_payload);
routed_fuzz_entry!(fuzz_tagging_xml, synth_tagging_xml, check_tagging_xml);
routed_fuzz_entry!(fuzz_tls_load, synth_tls_load, check_tls_load);
routed_fuzz_entry!(fuzz_traceparent, synth_traceparent, check_traceparent);
routed_fuzz_entry!(fuzz_update_release, synth_update_release, check_update_release);
routed_fuzz_entry!(fuzz_server_config, synth_server_config, check_server_config);
routed_fuzz_entry!(fuzz_cluster_rpc, synth_cluster_rpc, check_cluster_rpc);
routed_fuzz_entry!(fuzz_version_id, synth_version_id, check_version_id);

#[cfg(test)]
mod tests {
    use super::{
        check_checksum_headers, check_classify, check_copy_source, check_list_buckets_query,
        check_list_objects_query, check_meta_segment, check_object_attributes_header,
        check_precondition_headers, check_raw_s3_key, crc32c_sw,
    };
    use s3_server::manifest::Manifest;
    use s3_server::segment::{parse_block, BLOCK};

    #[test]
    fn checksum_headers_canonical_vectors_and_invalid_inputs() {
        for sample in [
            b"Qeh8oXvGiSo=".as_slice(),
            b"arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+0=".as_slice(),
            b"rosUhgp5mIg=".as_slice(),
            b"FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU=".as_slice(),
            b"1B2M2Y8AsgTpgAmY7PhCfg==".as_slice(),
            b"XUFAKrxLKna5cZ2REBfFkg==".as_slice(),
            b"bad!".as_slice(),
            b"AAAA".as_slice(),
            b"".as_slice(),
            &[0xFF, 0x00, b'\n', b'A'],
        ] {
            check_checksum_headers(sample);
        }
    }

    #[test]
    fn checksum_headers_rejects_non_canonical_pad_bits_round_trip() {
        check_checksum_headers(b"Qeh8oXvGiSp=");
        check_checksum_headers(b"arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+1=");
        check_checksum_headers(b"rpIg5gm=");
        check_checksum_headers(b"1B2M2Y8AsgTpgAmY7PhCfh==");
        check_checksum_headers(b"XUFAKrxLKna5cZ2REBfFkh==");
    }

    #[test]
    fn checksum_headers_corpus_seeds_hold_oracle() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/checksum_headers");
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read checksum_headers corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(!entries.is_empty());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_checksum_headers(&bytes);
        }
    }

    #[test]
    fn list_buckets_query_valid_and_invalid_bounds() {
        for sample in [
            b"max-buckets=1".as_slice(),
            b"max-buckets=10000".as_slice(),
            b"max-buckets=0".as_slice(),
            b"max-buckets=-1".as_slice(),
            b"max-buckets=abc".as_slice(),
            b"max-buckets=".as_slice(),
            b"continuation-token=zzz".as_slice(),
            b"continuation-token=626b742d61".as_slice(),
            b"max-buckets=1&continuation-token=626b742d61".as_slice(),
            b"".as_slice(),
        ] {
            check_list_buckets_query(sample);
        }
    }

    #[test]
    fn list_buckets_query_rejects_max_buckets_above_10000_never_clamps() {
        check_list_buckets_query(b"max-buckets=10001");
        check_list_buckets_query(b"max-buckets=2147483647");
    }

    #[test]
    fn list_buckets_query_rejects_non_hex_continuation_token_plus_prefix() {
        check_list_buckets_query(b"continuation-token=%2Ba");
    }

    #[test]
    fn raw_s3_key_percent_round_trip_and_unreadable_bytes() {
        for sample in [
            b"/uri-bkt/%AE%8A-".as_slice(),
            b"/uri-bkt/%C2%AE%C2%8A-".as_slice(),
            b"/uri-bkt/caf%C3%A9-%C2%AE".as_slice(),
            b"/bkt/a+b%20c%25%2F?partNumber=1".as_slice(),
            b"/%AE%8A-\nmybkt.s3.amazonaws.com".as_slice(),
            b"/bkt/%".as_slice(),
            b"/bkt/".as_slice(),
            b"/bkt".as_slice(),
            b"".as_slice(),
            &[0x00, 0x20, 0x25, 0x2B, 0x2F, 0x3F, 0xAE, 0x8A, 0xFF],
        ] {
            check_raw_s3_key(sample);
        }

        // Deterministic 10,000-case sweep over raw byte inputs, percent escapes, and vhost lines.
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let interesting: &[u8] = b"/%0123456789ABCDEFabcdef+?\n.localhosts3amazonawscom\xae\x8a\xff\x00 ";
        for i in 0..10_000 {
            let len = (next() % 96) as usize;
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                if i % 2 == 0 {
                    buf.push((next() & 0xff) as u8);
                } else {
                    buf.push(interesting[(next() as usize) % interesting.len()]);
                }
            }
            check_raw_s3_key(&buf);
        }
    }

    #[test]
    fn classify_canonical_operations_and_corpus_seeds() {
        for sample in [
            b"acl&versioning".as_slice(),
            b"=%ZZ".as_slice(),
            b"uploadId=1&partNumber=0".as_slice(),
            b"list-type=3".as_slice(),
            b"REQ:PUT\nbkt\nobj\n\nuploadId=1&partNumber=0".as_slice(),
        ] {
            check_classify(sample);
        }

        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/classify");
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read classify corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(entries.len() >= 48, "expected canonical + regression seeds, got {}", entries.len());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_classify(&bytes);
        }
    }

    #[test]
    fn list_objects_query_bounds_and_corpus_seeds() {
        for sample in [
            b"max-keys=-1".as_slice(),
            b"max-keys=99999999999999999999".as_slice(),
            b"continuation-token=%ZZ".as_slice(),
            b"encoding-type=URL".as_slice(),
            b"delimiter=".as_slice(),
            b"list-type=2&prefix=a/&delimiter=/&max-keys=500&encoding-type=url&fetch-owner=true".as_slice(),
        ] {
            check_list_objects_query(sample);
        }

        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/list_objects_query");
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read list_objects_query corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(entries.len() >= 6, "expected at least 6 named seeds, got {}", entries.len());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_list_objects_query(&bytes);
        }
    }

    #[test]
    fn object_attributes_header_bounds_and_corpus_seeds() {
        for sample in [
            b"ETag".as_slice(),
            b"ETag,ObjectSize".as_slice(),
            b" ETag , Checksum".as_slice(),
            b"etag".as_slice(),
            b"ETag,,".as_slice(),
            b"".as_slice(),
            b"ObjectParts\nx-amz-max-parts: -1".as_slice(),
            b"ETag\nStorageClass\nChecksum\nObjectParts\nObjectSize\nx-amz-max-parts: 2000\nx-amz-part-number-marker: 7".as_slice(),
            b"ObjectParts\nx-amz-max-parts: 0".as_slice(),
            b"ObjectParts\nx-amz-part-number-marker: nope".as_slice(),
        ] {
            check_object_attributes_header(sample);
        }

        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/object_attributes_header");
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read object_attributes_header corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(entries.len() >= 7, "expected at least 7 named seeds, got {}", entries.len());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_object_attributes_header(&bytes);
        }
    }

    #[test]
    fn meta_segment_round_trip_and_corpus_seeds() {
        for sample in [
            b"".as_slice(),
            b"bad",
            &[0u8; 64],
            &[0u8; BLOCK],
            &[65, 87, 83, 77, 2, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 1, 0, 0, 0, 1, 97, 0, 0, 0, 0],
        ] {
            check_meta_segment(sample);
        }

        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/meta_segment");
        let empty = std::fs::read(format!("{}/empty_block", dir)).expect("empty_block");
        assert_eq!(empty.len(), BLOCK);
        assert_eq!(
            crc32c_sw(&empty[..BLOCK - 4]),
            u32::from_le_bytes(empty[BLOCK - 4..BLOCK].try_into().unwrap())
        );
        assert!(parse_block(&empty, 0).is_err());

        let valid_block = std::fs::read(format!("{}/valid_block", dir)).expect("valid_block");
        assert!(parse_block(&valid_block, 0).is_ok());

        let flipped = std::fs::read(format!("{}/flipped_crc_block", dir)).expect("flipped_crc_block");
        assert!(parse_block(&flipped, 0).is_err());

        let valid_manifest = std::fs::read(format!("{}/valid_manifest", dir)).expect("valid_manifest");
        assert!(Manifest::decode(&valid_manifest).is_some());

        let truncated_manifest = std::fs::read(format!("{}/truncated_manifest", dir)).expect("truncated_manifest");
        assert!(Manifest::decode(&truncated_manifest).is_none());

        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read meta_segment corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(entries.len() >= 5, "expected at least 5 seeds, got {}", entries.len());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_meta_segment(&bytes);
        }
    }

    #[test]
    fn copy_source_round_trip_and_corpus_seeds() {
        for sample in [
            b"/b/k".as_slice(),
            b"b/k?versionId=null".as_slice(),
            b"b/%2F%2F".as_slice(),
            b"b/k?versionId=".as_slice(),
            b"/b".as_slice(),
            b"bytes=0-0".as_slice(),
            b"bytes=5-4".as_slice(),
            b"bytes=-1".as_slice(),
            b"bytes=0-18446744073709551616".as_slice(),
            b"bytes=+0-5".as_slice(),
            b"b/k%3Ffoo?versionId=v%261".as_slice(),
        ] {
            check_copy_source(sample);
        }

        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/copy_source");
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read copy_source corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(entries.len() >= 9, "expected at least 9 seeds, got {}", entries.len());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_copy_source(&bytes);
        }
    }

    #[test]
    fn precondition_headers_round_trip_and_corpus_seeds() {
        for sample in [
            b"*".as_slice(),
            b"\"a\", \"b\"".as_slice(),
            b"W/\"a\"".as_slice(),
            b"\"a\",,\"b\"".as_slice(),
            b"Sun, 06 Nov 1994 08:49:37 GMT".as_slice(),
            b"Sunday, 06-Nov-94 08:49:37 GMT".as_slice(),
            b"Feb 30 2026".as_slice(),
            b"\"a\", \"b\", \"c\"".as_slice(),
            &[195, 42],
        ] {
            check_precondition_headers(sample);
        }

        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/precondition_headers");
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read precondition_headers corpus dir")
            .map(|e| e.expect("corpus dir entry").path())
            .collect();
        entries.sort();
        assert!(entries.len() >= 8, "expected at least 8 seeds, got {}", entries.len());
        for path in entries {
            let bytes = std::fs::read(&path).expect("read corpus seed");
            check_precondition_headers(&bytes);
        }
    }

    #[test]
    fn sse_headers_and_payload_corpus_seeds() {
        for sample in [
            b"AES256\npO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=\nDWygnHRtgiJ77HCm+1rvHw==".as_slice(),
            b"AES256\npO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=\nDWygnHRtgiJ77HCm+1rvHw==\nAES256".as_slice(),
            b"AES192\nbad\nbad".as_slice(),
            b"".as_slice(),
        ] {
            super::check_sse_headers(sample);
        }
        let h_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/sse_headers");
        for entry in std::fs::read_dir(h_dir).expect("read sse_headers corpus") {
            let bytes = std::fs::read(entry.unwrap().path()).unwrap();
            super::check_sse_headers(&bytes);
        }
        let p_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/sse_payload");
        for entry in std::fs::read_dir(p_dir).expect("read sse_payload corpus") {
            let bytes = std::fs::read(entry.unwrap().path()).unwrap();
            super::check_sse_payload(&bytes);
        }
    }

    #[test]
    fn fuzz_mode_selector_is_80_guided_20_unguided() {
        use super::guided::{fuzz_mode_for_tag, route_fuzz_input, run_routed, FuzzMode};

        let mut guided_cnt = 0usize;
        let mut unguided_cnt = 0usize;
        for b in 0..250u8 {
            match fuzz_mode_for_tag(b) {
                FuzzMode::Guided => guided_cnt += 1,
                FuzzMode::Unguided => unguided_cnt += 1,
            }
        }
        assert_eq!(guided_cnt, 200);
        assert_eq!(unguided_cnt, 50);

        let raw_payload = b"arbitrary-raw-fuzz-bytes";
        let mut tagged_unguided = vec![0u8];
        tagged_unguided.extend_from_slice(raw_payload);
        assert_eq!(
            route_fuzz_input(&tagged_unguided),
            (FuzzMode::Unguided, raw_payload.as_slice())
        );

        let mut tagged_guided = vec![1u8];
        tagged_guided.extend_from_slice(raw_payload);
        assert_eq!(
            route_fuzz_input(&tagged_guided),
            (FuzzMode::Guided, raw_payload.as_slice())
        );

        static SAW_RAW: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        fn dummy_synth(_: &[u8]) -> Vec<u8> {
            b"SYNTH".to_vec()
        }
        fn dummy_check(d: &[u8]) {
            if d == b"arbitrary-raw-fuzz-bytes" {
                SAW_RAW.store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
        run_routed(&tagged_unguided, dummy_synth, dummy_check);
        assert!(SAW_RAW.load(std::sync::atomic::Ordering::Relaxed));
    }

    #[test]
    fn all_32_structured_synthesizers_reach_valid_parses_and_pass_routed_oracles() {
        use super::guided;
        use s3_server::attrs::{decode_attr_update, decode_tags, Attrs};
        use s3_server::manifest::Manifest;
        use s3_server::segment::parse_block;
        use s3_server::sse::{parse_awe1_header, parse_write_sse_headers};

        let seeds: &[&[u8]] = &[
            &[0, 1, 2, 3, 4, 5, 6, 7],
            &[1, 10, 20, 30, 40, 50, 60, 70],
            &[2, 11, 22, 33, 44, 55, 66, 77],
            &[3, 12, 24, 36, 48, 60, 72, 84],
            &[4, 15, 25, 35, 45, 55, 65, 75],
            &[5, 19, 29, 39, 49, 59, 69, 79],
            &[6, 21, 31, 41, 51, 61, 71, 81],
        ];

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_acl_xml(s)).into_owned();
            s3_server::acl::parse_acl_xml_structural(&txt).is_ok()
                || s3_server::acl::parse_ownership_xml(&txt).is_ok()
                || s3_server::acl::parse_pab_xml(&txt).is_ok()
        }), "acl_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_attrs_block(s);
            Attrs::decode(&b).is_ok() || decode_attr_update(&b).is_ok()
        }), "attrs_block synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_attrs_values(&[0, s[1], s[2], s[3]]);
            decode_tags(&b[1..]).is_ok()
        }), "attrs_values synth must hit Ok");

        assert!(guided::synth_authz(&seeds[0]).len() >= 12, "authz synth non-empty");

        assert!(seeds.iter().any(|s| {
            s3_server::decode_aws_chunked(&guided::synth_aws_chunked(s)).is_ok()
        }), "aws_chunked synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_bucket_policy(s)).into_owned();
            s3_server::policy::parse_bucket_policy_for_bucket(&txt, Some("fuzz-bkt")).is_ok()
        }), "bucket_policy synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_iam_config(s)).into_owned();
            s3_server::iam::Iam::parse(&txt).is_ok()
        }), "iam_config synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_checksum_headers(s);
            let txt = String::from_utf8_lossy(&b);
            s3_server::checksum::base64_decode(txt.lines().next().unwrap_or("")).is_some()
        }), "checksum_headers synth must hit Some");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_classify(s);
            let txt = String::from_utf8_lossy(&b);
            txt.starts_with("REQ:")
        }), "classify synth must produce structured request");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_copy_source(s)).into_owned();
            s3_server::ops::parse_copy_source(&txt).is_some()
                || s3_server::ops::multipart::parse_copy_source_range(&txt).is_ok()
        }), "copy_source synth must hit Ok/Some");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_cors_xml(s)).into_owned();
            s3_server::cors::parse_cors_xml(&txt).is_ok()
        }), "cors_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_form_upload(s);
            let mut p = s3_server::form_upload::FormParser::new("fuzzboundary", Default::default());
            p.push(&b[1..]).is_ok() && p.finish().is_ok()
        }), "form_upload synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_iso8601(s)).into_owned();
            s3_server::parse_iso8601_epoch(&txt).is_some()
                || s3_server::sigv4_time_from_http_date(&txt).is_some()
        }), "iso8601 synth must hit Some");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_lifecycle_config_xml(s)).into_owned();
            s3_server::lifecycle_config::parse_lifecycle_config_xml(&txt).is_ok()
        }), "lifecycle_config_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_lifecycle_xml(s)).into_owned();
            s3_server::parse_lifecycle_xml(&txt).is_ok()
        }), "lifecycle_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_list_buckets_query(s);
            String::from_utf8_lossy(&b).contains("max-buckets=")
        }), "list_buckets_query synth must produce valid query");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_list_objects_query(s);
            let txt = String::from_utf8_lossy(&b);
            let mut m = std::collections::HashMap::new();
            for pair in txt.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    m.insert(k.to_string(), v.to_string());
                }
            }
            s3_server::ops::bucket::parse_list_objects_query(&m, true).is_ok()
        }), "list_objects_query synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_meta_segment(s);
            Manifest::decode(&b).is_some() || parse_block(&b, 0).is_ok()
        }), "meta_segment synth must hit Ok/Some");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_object_attributes_header(s);
            let txt = String::from_utf8_lossy(&b);
            let mut h = hyper::header::HeaderMap::new();
            if let Some(first) = txt.lines().next() {
                if let Ok(hv) = hyper::header::HeaderValue::from_str(first) {
                    h.insert("x-amz-object-attributes", hv);
                }
            }
            s3_server::ops::object::parse_object_attributes_headers(&h).is_ok()
        }), "object_attributes_header synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_object_lock_xml(s)).into_owned();
            s3_server::object_lock::parse_lock_configuration(&txt).is_ok()
                || s3_server::object_lock::parse_retention(&txt).is_ok()
                || s3_server::object_lock::parse_legal_hold(&txt).is_ok()
        }), "object_lock_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_parse_size(s)).into_owned();
            s3_server::memory::parse_size(&txt).is_some()
        }), "parse_size synth must hit Some");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_post_policy(s);
            let b64 = s3_server::bucket_config::base64_encode(&b);
            s3_server::post_object::parse_policy(&b64).is_ok()
        }), "post_policy synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_precondition_headers(s)).into_owned();
            s3_server::precondition::parse_http_date(&txt).is_some() || txt.contains('"')
        }), "precondition_headers synth must produce valid date or quoted ETag");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_range(s);
            let sz = u64::from_le_bytes(b[..8].try_into().unwrap());
            let actual = if b[8] & 1 == 0 {
                sz % (1 << 40)
            } else {
                s3_server::VERIFY_WHILE_SENDING_MIN + 1 + (sz % (1 << 34))
            };
            let hdr = String::from_utf8_lossy(&b[9..]);
            matches!(s3_server::parse_range_header(&hdr, actual), Ok(Some(_)))
        }), "range synth must hit Ok(Some(_))");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_raw_s3_key(s)).into_owned();
            s3_server::raw_s3_key(&txt, None).is_some()
        }), "raw_s3_key synth must hit Some");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_request_xml(s)).into_owned();
            s3_server::request_xml::parse_delete_objects(&txt).is_ok()
                || s3_server::request_xml::parse_versioning(&txt).is_ok()
                || s3_server::request_xml::parse_complete_multipart(&txt).is_ok()
        }), "request_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_s3_target(s);
            let txt = String::from_utf8_lossy(&b);
            let mut p = txt.splitn(2, '\n');
            matches!(
                s3_server::parse_s3_target(p.next().unwrap_or(""), p.next()),
                s3_server::ParsedTarget::Object { .. }
            )
        }), "s3_target synth must hit Object");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_sigv4(s)).into_owned();
            txt.contains("AWS4-HMAC-SHA256 ") && txt.contains("Signature=")
        }), "sigv4 synth must generate SigV4 skeleton");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_sse_headers(s);
            let txt = String::from_utf8_lossy(&b);
            let mut p = txt.split('\n');
            let mut h = hyper::header::HeaderMap::new();
            if let Some(a) = p.next() {
                h.insert(s3_server::sse::HDR_SSE_C_ALGO, a.parse().unwrap());
            }
            if let Some(k) = p.next() {
                h.insert(s3_server::sse::HDR_SSE_C_KEY, k.parse().unwrap());
            }
            if let Some(m) = p.next().filter(|s| !s.is_empty()) {
                h.insert(s3_server::sse::HDR_SSE_C_KEY_MD5, m.parse().unwrap());
            }
            matches!(parse_write_sse_headers(&h), Ok(Some(_)))
        }), "sse_headers synth must hit Ok(Some(_))");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_compress(s);
            b.len() > 16 && s3_server::compress::decode(&b[16..]).is_ok()
        }), "compress synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            parse_awe1_header(&guided::synth_sse_payload(s)).is_ok()
        }), "sse_payload synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_tagging_xml(s)).into_owned();
            s3_server::tagging::parse_tagging_xml(&txt, s3_server::tagging::Scope::Object).is_ok()
        }), "tagging_xml synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_traceparent(s)).into_owned();
            s3_server::trace::parse_traceparent(&txt).is_some()
        }), "traceparent synth must hit Some");

        assert!(seeds.iter().any(|s| {
            let txt = String::from_utf8_lossy(&guided::synth_version_id(s)).into_owned();
            s3_server::versions::parse_id(&txt).is_some()
        }), "version_id synth must hit Some");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_update_release(s);
            let txt = String::from_utf8_lossy(&b);
            s3_server::update::parse_sha256_file(&b).is_ok()
                || s3_server::update::SemVer::parse(&txt).is_ok()
                || s3_server::update::parse_ed25519_pubkey_text(&txt).is_ok()
        }), "update_release synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_server_config(s);
            let txt = String::from_utf8_lossy(&b);
            s3_server::bucket_config::parse_manifest(&txt).is_ok()
                || s3_server::sse::SseKmsStore::parse_toml(&b).is_ok()
        }), "server_config synth must hit Ok");

        assert!(seeds.iter().any(|s| {
            let b = guided::synth_tls_load(s);
            let txt = String::from_utf8_lossy(&b);
            txt.parse::<s3_server::tls::ClientCertMode>().is_ok()
                || txt.contains("BEGIN CERTIFICATE")
        }), "tls_load synth must hit Ok or PEM skeleton");

        let all_fuzzers: &[fn(&[u8])] = &[
            super::fuzz_acl_xml,
            super::fuzz_attrs_block,
            super::fuzz_attrs_values,
            super::fuzz_authz,
            super::fuzz_aws_chunked,
            super::fuzz_bucket_policy,
            super::fuzz_checksum_headers,
            super::fuzz_classify,
            super::fuzz_cluster_rpc,
            super::fuzz_compress,
            super::fuzz_copy_source,
            super::fuzz_cors_xml,
            super::fuzz_form_upload,
            super::fuzz_iam_config,
            super::fuzz_iso8601,
            super::fuzz_lifecycle_config_xml,
            super::fuzz_lifecycle_xml,
            super::fuzz_list_buckets_query,
            super::fuzz_list_objects_query,
            super::fuzz_meta_segment,
            super::fuzz_object_attributes_header,
            super::fuzz_object_lock_xml,
            super::fuzz_parse_size,
            super::fuzz_post_policy,
            super::fuzz_precondition_headers,
            super::fuzz_range,
            super::fuzz_raw_s3_key,
            super::fuzz_request_xml,
            super::fuzz_s3_target,
            super::fuzz_server_config,
            super::fuzz_sigv4,
            super::fuzz_sse_headers,
            super::fuzz_sse_payload,
            super::fuzz_tagging_xml,
            super::fuzz_tls_load,
            super::fuzz_traceparent,
            super::fuzz_update_release,
            super::fuzz_version_id,
        ];
        assert_eq!(all_fuzzers.len(), 38);

        for f in all_fuzzers {
            for tag in [0u8, 1, 2, 3, 4, 5, 8] {
                let mut input = vec![tag];
                input.extend_from_slice(&[9, 17, 25, 33, 41, 49, 57, 65]);
                f(&input);
            }
            f(&[]);
        }
        // Regression for PR #818 Fuzz iam_config crash: literal '*' in text must match '*'.
        super::fuzz_iam_config(&[110, 42, 255, 255, 105, 111, 110]);
        super::check_iam_config(b"*secret");
    }

    #[test]
    fn sim_joint_storage_corpus_seeds_and_routed_80_20_pass() {
        let j_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/sim_joint_storage");
        let mut entries: Vec<_> = std::fs::read_dir(j_dir)
            .expect("read sim_joint_storage corpus dir")
            .filter_map(|e| Some(e.ok()?.path()))
            .filter(|p| p.is_file())
            .collect();
        entries.sort();
        assert!(
            entries.len() >= 5,
            "expected at least 5 sim_joint_storage corpus seeds, got {}",
            entries.len()
        );
        for path in entries {
            let bytes = std::fs::read(&path).expect("read joint corpus seed");
            let r1 = s3_server::sim_joint::run_joint_fuzz_input_routed(&bytes, None)
                .unwrap_or_else(|e| panic!("seed {} failed: {}", path.display(), e));
            let r2 = s3_server::sim_joint::run_joint_fuzz_input_routed(&bytes, None)
                .unwrap_or_else(|e| panic!("seed {} repeat failed: {}", path.display(), e));
            assert_eq!(r1, r2, "non-deterministic joint seed {}", path.display());
        }
    }

    #[test]
    fn compress_oracle_malformed_blocks_and_corpus_seeds_pass() {
        use s3_server::compress::{self, CompressError, BLOCK, PREFIX_LEN};

        // Valid multi-block payload spanning 3 blocks (across 64 KiB boundaries).
        let raw: Vec<u8> = (0..(BLOCK * 2 + 137))
            .map(|i| b"awanfs-zstd-block-compression-test-vector "[i % 42])
            .collect();
        let enc = compress::encode(&raw).expect("compressible multi-block payload");
        assert_eq!(compress::logical_size(&enc), Some(raw.len() as u64));
        assert_eq!(compress::decode(&enc).unwrap(), raw);

        // 1. Truncated headers, block table, and frame payload.
        for cut in [0, 1, 3, 4, 8, 16, PREFIX_LEN - 1, PREFIX_LEN, PREFIX_LEN + 4, enc.len() - 1] {
            assert!(
                matches!(compress::decode(&enc[..cut]), Err(CompressError::Malformed(_))),
                "cut at {} must be Malformed",
                cut
            );
            super::check_compress(&enc[..cut]);
        }

        // 2. Bad magic.
        let mut bad_magic = enc.clone();
        bad_magic[0..4].copy_from_slice(b"NOPE");
        assert!(matches!(compress::decode(&bad_magic), Err(CompressError::Malformed(_))));

        // 3. Zero and oversized block sizes (> MAX_BLOCK = 16 MiB).
        for bad_bs in [0u32, 16 * 1024 * 1024 + 1, u32::MAX] {
            let mut b = enc.clone();
            b[4..8].copy_from_slice(&bad_bs.to_le_bytes());
            assert!(matches!(compress::decode(&b), Err(CompressError::Malformed(_))));
        }

        // 4. Mismatched block count and huge block count table overflow.
        let mut bad_count = enc.clone();
        bad_count[16..20].copy_from_slice(&99u32.to_le_bytes());
        assert!(matches!(compress::decode(&bad_count), Err(CompressError::Malformed(_))));
        let mut huge_count = enc.clone();
        huge_count[4..8].copy_from_slice(&1u32.to_le_bytes());
        huge_count[8..16].copy_from_slice(&(u32::MAX as u64).to_le_bytes());
        huge_count[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(compress::decode(&huge_count), Err(CompressError::Malformed(_))));

        // 5. Oversized block length running past payload.
        let mut huge_frame = enc.clone();
        huge_frame[PREFIX_LEN..PREFIX_LEN + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(compress::decode(&huge_frame), Err(CompressError::Malformed(_))));

        // 6. Trailing bytes after the last block.
        let mut trailing = enc.clone();
        trailing.push(0xAA);
        assert!(matches!(compress::decode(&trailing), Err(CompressError::Malformed(_))));

        // 7. Corrupted zstd frame bytes / bad checksum inside block 0.
        let mut bad_frame = enc.clone();
        let last_idx = bad_frame.len() - 1;
        bad_frame[last_idx] ^= 0xFF;
        assert!(matches!(compress::decode(&bad_frame), Err(CompressError::BadBlock(_))));

        // 8. Exercise check_compress and fuzz_compress on all malformed variants + corpus seeds.
        for variant in [&bad_magic, &bad_count, &huge_count, &huge_frame, &trailing, &bad_frame] {
            let mut framed = Vec::with_capacity(16 + variant.len());
            framed.extend_from_slice(&(BLOCK as u64 - 5).to_le_bytes());
            framed.extend_from_slice(&(BLOCK as u64 + 5).to_le_bytes());
            framed.extend_from_slice(variant);
            super::check_compress(&framed);
        }

        let corpus_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/compress");
        let mut entries: Vec<_> = std::fs::read_dir(corpus_dir)
            .expect("read compress corpus dir")
            .filter_map(|e| Some(e.ok()?.path()))
            .filter(|p| p.is_file())
            .collect();
        entries.sort();
        assert!(!entries.is_empty(), "expected compress corpus seeds");
        for path in entries {
            let bytes = std::fs::read(&path).expect("read compress corpus seed");
            super::check_compress(&bytes);
            super::fuzz_compress(&bytes);
        }
    }

    #[test]
    fn rc_fuzz_targets_oracles_and_corpus_seeds_pass() {
        let targets: &[(&str, fn(&[u8]), fn(&[u8]))] = &[
            ("update_release", super::check_update_release, super::fuzz_update_release),
            ("server_config", super::check_server_config, super::fuzz_server_config),
            ("tls_load", super::check_tls_load, super::fuzz_tls_load),
            ("cluster_rpc", super::check_cluster_rpc, super::fuzz_cluster_rpc),
            ("clock_checkpoint", super::check_clock_checkpoint, super::fuzz_clock_checkpoint),
            ("bucket_logging_xml", super::check_bucket_logging_xml, super::fuzz_bucket_logging_xml),
            ("simd_md5", super::check_simd_md5, super::fuzz_simd_md5),
        ];
        for &(name, check_fn, fuzz_fn) in targets {
            let corpus_dir = format!("{}/corpus/{}", env!("CARGO_MANIFEST_DIR"), name);
            let mut entries: Vec<_> = std::fs::read_dir(&corpus_dir)
                .unwrap_or_else(|e| panic!("read {} corpus dir: {}", name, e))
                .filter_map(|e| Some(e.ok()?.path()))
                .filter(|p| p.is_file())
                .collect();
            entries.sort();
            assert!(
                entries.len() >= 3,
                "expected at least 3 corpus seeds for {}, got {}",
                name,
                entries.len()
            );
            for path in entries {
                let bytes = std::fs::read(&path).expect("read corpus seed");
                check_fn(&bytes);
                fuzz_fn(&bytes);
            }
        }
    }
}
