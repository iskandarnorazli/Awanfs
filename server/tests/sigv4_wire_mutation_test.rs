//! Adversarial wire-mutation negative controls for SigV4 scope, payload integrity,
//! streaming framing, and XML checksum verification (Unit 1, issue #882).
//!
//! Compliant SDK conformance suites (s3-tests, mint, boto3) always sign every
//! x-amz-* header and send matching x-amz-content-sha256 digests. These tests
//! take *valid* signed and presigned requests over real HTTP and mutate unsigned
//! wire dimensions.

use reqwest::{Method, StatusCode};
use s3_server::request_log::clf_time;
use s3_server::{
    compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
    SigV4KeyCache,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const ACCESS_KEY: &str = "AKIAWIRETEST00000001";
const SECRET_KEY: &str = "WireTestSecretKey0123456789abcdef01234567";
const REGION: &str = "us-east-1";

fn amz_date(secs: u64) -> String {
    let t = clf_time(secs);
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!(
        "{}{:02}{}T{}{}{}Z",
        &t[7..11],
        m,
        &t[0..2],
        &t[12..14],
        &t[15..17],
        &t[18..20]
    )
}

fn now_amz_date() -> String {
    amz_date(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
}

async fn boot_server() -> (SocketAddr, s3_server::ServerHandle) {
    let mut state = S3ServiceState::new();
    state.auth = AuthConfig {
        credentials: Some((ACCESS_KEY.to_string(), SECRET_KEY.to_string())),
        allow_anonymous: false,
    };
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::new(state))
        .await
        .expect("start_s3_reactor");
    let addr = handle.local_addr;
    (addr, handle)
}

fn canonical_query(query: &str) -> String {
    let mut q: Vec<(String, String)> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (k.to_string(), v.to_string()),
            None => (p.to_string(), String::new()),
        })
        .collect();
    q.sort();
    q.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

#[allow(clippy::too_many_arguments)]
fn build_signed_request(
    client: &reqwest::Client,
    method: Method,
    host: &str,
    path: &str,
    query: &str,
    extra_signed: &[(&str, &str)],
    extra_unsigned: &[(&str, &str)],
    payload_hash: &str,
    body: Vec<u8>,
    service: &str,
    date_override: Option<&str>,
    include_host_in_signed: bool,
    include_sha_header: bool,
) -> reqwest::RequestBuilder {
    let date = now_amz_date();
    let date8 = date_override.unwrap_or(&date[..8]);

    let mut hdrs: Vec<(String, String)> = Vec::new();
    if include_host_in_signed {
        hdrs.push(("host".to_string(), host.to_string()));
    }
    hdrs.push(("x-amz-date".to_string(), date.clone()));
    if include_sha_header {
        hdrs.push(("x-amz-content-sha256".to_string(), payload_hash.to_string()));
    }
    for (k, v) in extra_signed {
        hdrs.push((k.to_ascii_lowercase(), v.trim().to_string()));
    }
    hdrs.sort_by(|a, b| a.0.cmp(&b.0));

    let canonical_headers: String = hdrs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_names: String = hdrs
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let cq = canonical_query(query);
    let canonical = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.as_str(),
        path,
        cq,
        canonical_headers,
        signed_names,
        payload_hash
    );
    let scope = format!("{date8}/{REGION}/{service}/aws4_request");
    let sts = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), SECRET_KEY, date8, REGION, service, &sts);

    let url = if query.is_empty() {
        format!("http://{host}{path}")
    } else {
        format!("http://{host}{path}?{query}")
    };
    let mut req = client.request(method, url).header("x-amz-date", &date);
    if include_sha_header {
        req = req.header("x-amz-content-sha256", payload_hash);
    }
    for (k, v) in extra_signed {
        req = req.header(*k, *v);
    }
    for (k, v) in extra_unsigned {
        req = req.header(*k, *v);
    }
    req.header(
        "authorization",
        format!(
            "AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, SignedHeaders={signed_names}, Signature={sig}"
        ),
    )
    .body(body)
}

fn presign_url(
    method: &Method,
    host: &str,
    path: &str,
    extra_query: &str,
    service: &str,
) -> String {
    let date = now_amz_date();
    let date8 = &date[..8];
    let cred = format!("{ACCESS_KEY}/{date8}/{REGION}/{service}/aws4_request");
    let cred_enc = cred.replace('/', "%2F");
    let mut query = format!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={cred_enc}&X-Amz-Date={date}&X-Amz-Expires=300&X-Amz-SignedHeaders=host"
    );
    if !extra_query.is_empty() {
        query = format!("{extra_query}&{query}");
    }
    let cq = canonical_query(&query);
    let canonical = format!(
        "{}\n{}\n{}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD",
        method.as_str(),
        path,
        cq,
        host
    );
    let scope = format!("{date8}/{REGION}/{service}/aws4_request");
    let sts = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), SECRET_KEY, date8, REGION, service, &sts);
    format!("http://{host}{path}?{query}&X-Amz-Signature={sig}")
}

async fn create_bucket(client: &reqwest::Client, host: &str, bucket: &str) {
    let empty_hash = sha256_hex(b"");
    let resp = build_signed_request(
        client,
        Method::PUT,
        host,
        &format!("/{bucket}"),
        "",
        &[],
        &[],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "create_bucket({bucket}) failed: {body}");
}

async fn put_object(client: &reqwest::Client, host: &str, bucket: &str, key: &str, data: &[u8]) {
    let hash = sha256_hex(data);
    let resp = build_signed_request(
        client,
        Method::PUT,
        host,
        &format!("/{bucket}/{key}"),
        "",
        &[],
        &[],
        &hash,
        data.to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "put_object({bucket}/{key}) failed: {body}");
}

#[tokio::test]
async fn c1_pickbucket_presigned_put_rejects_unsigned_copy_source() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "secret-src").await;
    create_bucket(&client, &host, "attacker-dst").await;
    put_object(&client, &host, "secret-src", "crown-jewel.txt", b"TOP-SECRET-DATA").await;

    let url = presign_url(&Method::PUT, &host, "/attacker-dst/exfil.txt", "", "s3");
    let resp = client
        .put(&url)
        .header("x-amz-copy-source", "/secret-src/crown-jewel.txt")
        .body(Vec::<u8>::new())
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "PickBucket must be rejected with 400, got {status}: {body}"
    );
    assert!(
        body.contains("<Code>AuthorizationQueryParametersError</Code>"),
        "expected AuthorizationQueryParametersError, got: {body}"
    );
}

#[tokio::test]
async fn c1_header_auth_rejects_unsigned_x_amz_headers_and_missing_host() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "wire-bucket").await;

    let data = b"hello";
    let hash = sha256_hex(data);
    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/wire-bucket/obj1",
        "",
        &[],
        &[("x-amz-acl", "public-read")],
        &hash,
        data.to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "unsigned x-amz-acl must fail: {body}");
    assert!(
        body.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "expected AuthorizationHeaderMalformed, got: {body}"
    );

    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/wire-bucket/obj2",
        "",
        &[],
        &[],
        &hash,
        data.to_vec(),
        "s3",
        None,
        false,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "missing signed host must fail: {body}");
    assert!(
        body.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "expected AuthorizationHeaderMalformed, got: {body}"
    );

    // Unsigned x-amz-sdk-checksum-algorithm is consumed by handlers and MUST NOT be exempted
    // alongside telemetry-only SDK headers.
    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/wire-bucket/obj-cksum",
        "",
        &[],
        &[("x-amz-sdk-checksum-algorithm", "SHA256")],
        &hash,
        data.to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "unsigned x-amz-sdk-checksum-algorithm must fail: {body}");
    assert!(
        body.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "expected AuthorizationHeaderMalformed, got: {body}"
    );

    // Unsigned x-awanfs-durability must also be rejected (prevents silent durability downgrade).
    let empty_hash = sha256_hex(b"");
    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/wire-bucket",
        "durability",
        &[],
        &[("x-awanfs-durability", "fast")],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "unsigned x-awanfs-durability must fail: {body}");
    assert!(
        body.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "expected AuthorizationHeaderMalformed, got: {body}"
    );
}

#[tokio::test]
async fn h1_missing_or_bogus_x_amz_content_sha256_rejected() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "sha-bucket").await;

    let empty_hash = sha256_hex(b"");
    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/sha-bucket/no-sha",
        "",
        &[],
        &[],
        &empty_hash,
        b"non-empty-body".to_vec(),
        "s3",
        None,
        true,
        false,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "missing x-amz-content-sha256 must fail: {body}"
    );

    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/sha-bucket/bogus-sha",
        "",
        &[],
        &[],
        "NOT-A-VALID-SHA256-OR-TOKEN",
        b"tampered".to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "bogus x-amz-content-sha256 must fail: {body}"
    );
}

#[tokio::test]
async fn c3_control_plane_endpoints_reject_body_tampering() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "cp-bucket").await;
    put_object(&client, &host, "cp-bucket", "keep.txt", b"safe").await;

    // Create an Object-Lock-enabled bucket so ?retention, ?legal-hold, and ?object-lock reach body verification.
    let empty_hash = sha256_hex(b"");
    let lock_bkt_resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/cp-lock-bucket",
        "",
        &[("x-amz-bucket-object-lock-enabled", "true")],
        &[],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(lock_bkt_resp.status(), StatusCode::OK);
    put_object(&client, &host, "cp-lock-bucket", "keep.txt", b"safe").await;

    let wrong_hash = sha256_hex(b"signed-for-something-else");

    let cases: Vec<(Method, &str, &str, &[u8])> = vec![
        (
            Method::PUT,
            "/cp-bucket",
            "policy",
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::cp-bucket/*"}]}"#,
        ),
        (
            Method::POST,
            "/cp-bucket",
            "delete",
            br#"<Delete><Object><Key>keep.txt</Key></Object></Delete>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "versioning",
            br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "tagging",
            br#"<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket/keep.txt",
            "tagging",
            br#"<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "publicAccessBlock",
            br#"<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls></PublicAccessBlockConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "website",
            br#"<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "logging",
            br#"<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "encryption",
            br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "acl",
            br#"<AccessControlPolicy><Owner><ID>root</ID></Owner><AccessControlList/></AccessControlPolicy>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket/keep.txt",
            "acl",
            br#"<AccessControlPolicy><Owner><ID>root</ID></Owner><AccessControlList/></AccessControlPolicy>"#,
        ),
        (
            Method::PUT,
            "/cp-lock-bucket/keep.txt",
            "retention",
            br#"<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2099-01-01T00:00:00Z</RetainUntilDate></Retention>"#,
        ),
        (
            Method::PUT,
            "/cp-lock-bucket/keep.txt",
            "legal-hold",
            br#"<LegalHold><Status>ON</Status></LegalHold>"#,
        ),
        (
            Method::PUT,
            "/cp-lock-bucket",
            "object-lock",
            br#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "lifecycle",
            br#"<LifecycleConfiguration><Rule><ID>r1</ID><Filter/><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "cors",
            br#"<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "ownershipControls",
            br#"<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>"#,
        ),
        (
            Method::PUT,
            "/cp-bucket",
            "durability",
            br#"<DurabilityConfiguration><Mode>strict</Mode></DurabilityConfiguration>"#,
        ),
        (
            Method::PUT,
            "/cp-new-bucket",
            "",
            br#"<CreateBucketConfiguration><LocationConstraint>us-east-1</LocationConstraint></CreateBucketConfiguration>"#,
        ),
    ];

    for (method, path, query, body_bytes) in cases {
        let resp = build_signed_request(
            &client,
            method.clone(),
            &host,
            path,
            query,
            &[],
            &[],
            &wrong_hash,
            body_bytes.to_vec(),
            "s3",
            None,
            true,
            true,
        )
        .send()
        .await
        .unwrap();
        let status = resp.status();
        let resp_body = resp.text().await.unwrap();
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{method} {path}?{query} accepted tampered body: {resp_body}"
        );
        assert!(
            resp_body.contains("<Code>XAmzContentSHA256Mismatch</Code>"),
            "{method} {path}?{query} expected XAmzContentSHA256Mismatch, got: {resp_body}"
        );
    }

    // CompleteMultipartUpload body tampering + unsigned CopyObject/CreateMultipartUpload header mutations.
    let empty_hash = sha256_hex(b"");
    let init = build_signed_request(
        &client,
        Method::POST,
        &host,
        "/cp-bucket/mpu-tamper.bin",
        "uploads",
        &[],
        &[],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    let init_body = init.text().await.unwrap();
    let upload_id = init_body
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();

    let tampered_complete = build_signed_request(
        &client,
        Method::POST,
        &host,
        "/cp-bucket/mpu-tamper.bin",
        &format!("uploadId={upload_id}"),
        &[],
        &[],
        &wrong_hash,
        b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"00\"</ETag></Part></CompleteMultipartUpload>".to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(tampered_complete.status(), StatusCode::BAD_REQUEST);
    assert!(
        tampered_complete
            .text()
            .await
            .unwrap()
            .contains("<Code>XAmzContentSHA256Mismatch</Code>"),
        "CompleteMultipartUpload with wrong payload digest must fail with XAmzContentSHA256Mismatch"
    );

    // Unsigned x-amz-metadata-directive on CopyObject must be rejected.
    let unsigned_copy_dir = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/cp-bucket/copied.txt",
        "",
        &[("x-amz-copy-source", "/cp-bucket/keep.txt")],
        &[("x-amz-metadata-directive", "REPLACE")],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(unsigned_copy_dir.status(), StatusCode::BAD_REQUEST);
    assert!(
        unsigned_copy_dir
            .text()
            .await
            .unwrap()
            .contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "unsigned x-amz-metadata-directive must fail with AuthorizationHeaderMalformed"
    );

    // Unsigned x-amz-copy-source-range on UploadPartCopy must be rejected.
    let unsigned_upc_range = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/cp-bucket/mpu-tamper.bin",
        &format!("partNumber=1&uploadId={upload_id}"),
        &[("x-amz-copy-source", "/cp-bucket/keep.txt")],
        &[("x-amz-copy-source-range", "bytes=0-1")],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(unsigned_upc_range.status(), StatusCode::BAD_REQUEST);
    assert!(
        unsigned_upc_range
            .text()
            .await
            .unwrap()
            .contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "unsigned x-amz-copy-source-range must fail with AuthorizationHeaderMalformed"
    );

    // Unsigned x-amz-server-side-encryption on CreateMultipartUpload must be rejected.
    let unsigned_mpu_sse = build_signed_request(
        &client,
        Method::POST,
        &host,
        "/cp-bucket/mpu-sse.bin",
        "uploads",
        &[],
        &[("x-amz-server-side-encryption", "AES256")],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(unsigned_mpu_sse.status(), StatusCode::BAD_REQUEST);
    assert!(
        unsigned_mpu_sse
            .text()
            .await
            .unwrap()
            .contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "unsigned x-amz-server-side-encryption on CreateMultipartUpload must fail"
    );
}

#[tokio::test]
async fn m1_dual_auth_wrong_service_and_date_mismatch_rejected() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "scope-bucket").await;
    let empty_hash = sha256_hex(b"");

    // 1. Cross-service credential scope (`iam` instead of `s3`).
    let resp = build_signed_request(
        &client,
        Method::GET,
        &host,
        "/scope-bucket",
        "",
        &[],
        &[],
        &empty_hash,
        Vec::new(),
        "iam",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "non-s3 service must fail: {body}");
    assert!(body.contains("<Code>AuthorizationHeaderMalformed</Code>"), "got: {body}");

    // 2. Credential date8 != x-amz-date[..8].
    let resp = build_signed_request(
        &client,
        Method::GET,
        &host,
        "/scope-bucket",
        "",
        &[],
        &[],
        &empty_hash,
        Vec::new(),
        "s3",
        Some("20000101"),
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "date8 mismatch must fail: {body}");
    assert!(body.contains("<Code>AuthorizationHeaderMalformed</Code>"), "got: {body}");

    // 3. Dual auth: both Authorization header AND presigned query params.
    let presigned_url = presign_url(&Method::GET, &host, "/scope-bucket", "", "s3");
    let (_, query) = presigned_url.split_once('?').unwrap();
    let resp = build_signed_request(
        &client,
        Method::GET,
        &host,
        "/scope-bucket",
        query,
        &[],
        &[],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "dual auth must fail: {body}");
    assert!(
        body.contains("<Code>InvalidArgument</Code>")
            || body.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "expected InvalidArgument or AuthorizationHeaderMalformed, got: {body}"
    );
}

#[tokio::test]
async fn h9_unknown_streaming_token_rejected() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "stream-bucket").await;

    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/stream-bucket/fake.bin",
        "",
        &[],
        &[],
        "STREAMING-FAKE-UNSIGNED-BYPASS",
        b"5\r\nhello\r\n0\r\n\r\n".to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "unknown STREAMING-* must fail: {body}");
}

#[tokio::test]
async fn h12_missing_declared_trailer_checksum_rejected() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "trailer-bucket").await;

    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/trailer-bucket/missing-trailer.bin",
        "",
        &[
            ("x-amz-decoded-content-length", "5"),
            ("x-amz-trailer", "x-amz-checksum-crc32"),
            ("content-encoding", "aws-chunked"),
        ],
        &[],
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        b"5\r\nhello\r\n0\r\n\r\n".to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "missing declared trailer must fail: {body}");
    assert!(
        body.contains("<Code>BadDigest</Code>") || body.contains("<Code>InvalidRequest</Code>"),
        "expected BadDigest or InvalidRequest, got: {body}"
    );
}

#[tokio::test]
async fn h13_complete_multipart_xml_namespaced_part_checksum_verified() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "mpu-bucket").await;

    let empty_hash = sha256_hex(b"");
    let resp = build_signed_request(
        &client,
        Method::POST,
        &host,
        "/mpu-bucket/obj.bin",
        "uploads",
        &[("x-amz-checksum-algorithm", "SHA256")],
        &[],
        &empty_hash,
        Vec::new(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "CreateMultipartUpload failed: {body}");
    let upload_id = body
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();

    let part_data = b"part-one-data";
    let part_hash = sha256_hex(part_data);
    let resp = build_signed_request(
        &client,
        Method::PUT,
        &host,
        "/mpu-bucket/obj.bin",
        &format!("partNumber=1&uploadId={upload_id}"),
        &[],
        &[],
        &part_hash,
        part_data.to_vec(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let etag = resp
        .headers()
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let xml = format!(
        r#"<CompleteMultipartUpload><Part xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><PartNumber>1</PartNumber><ETag>{etag}</ETag><ChecksumSHA256>AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=</ChecksumSHA256></Part></CompleteMultipartUpload>"#
    );
    let xml_hash = sha256_hex(xml.as_bytes());
    let resp = build_signed_request(
        &client,
        Method::POST,
        &host,
        "/mpu-bucket/obj.bin",
        &format!("uploadId={upload_id}"),
        &[],
        &[],
        &xml_hash,
        xml.into_bytes(),
        "s3",
        None,
        true,
        true,
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "namespaced <Part xmlns=...> with wrong ChecksumSHA256 must fail: {body}"
    );
    assert!(
        body.contains("<Code>InvalidRequest</Code>")
            || body.contains("<Code>InvalidDigest</Code>")
            || body.contains("<Code>BadDigest</Code>")
            || body.contains("<Code>InvalidPart</Code>"),
        "expected checksum mismatch error, got: {body}"
    );
}
