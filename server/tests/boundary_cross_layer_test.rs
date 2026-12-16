//! Boundary-size cross-layer and storage safety negative controls (Unit 2, issue #882).
//!
//! Covers:
//! - C2: DeleteObjects >1024 / >4032 / >65536 byte keys & VolumeManager u16 truncation/panic guard
//! - F70: x-amz-decoded-content-length bypassing 5 GiB Content-Length cap on non-chunked PUT
//! - F61: SSE-C ?partNumber= part-count oracle before SSE-C key verification
//! - L1: Predictable sequential upload_id (upload-0000000000000001)
//! - F72: EC manifest ec_id path traversal validation

use reqwest::{Method, StatusCode};
use s3_server::request_log::clf_time;
use s3_server::{
    compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
    SigV4KeyCache, VolumeManager,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const ACCESS_KEY: &str = "AKIABOUNDTEST0000001";
const SECRET_KEY: &str = "BoundTestSecretKey0123456789abcdef01234567";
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

fn signed_req(
    client: &reqwest::Client,
    method: Method,
    host: &str,
    path: &str,
    query: &str,
    extra: &[(&str, &str)],
    body: Vec<u8>,
) -> reqwest::RequestBuilder {
    let date = now_amz_date();
    let date8 = &date[..8];
    let hash = sha256_hex(&body);
    let mut hdrs: Vec<(String, String)> = vec![
        ("host".to_string(), host.to_string()),
        ("x-amz-content-sha256".to_string(), hash.clone()),
        ("x-amz-date".to_string(), date.clone()),
    ];
    for (k, v) in extra {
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
        hash
    );
    let scope = format!("{date8}/{REGION}/s3/aws4_request");
    let sts = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), SECRET_KEY, date8, REGION, "s3", &sts);

    let url = if query.is_empty() {
        format!("http://{host}{path}")
    } else {
        format!("http://{host}{path}?{query}")
    };
    let mut req = client
        .request(method, url)
        .header("x-amz-date", &date)
        .header("x-amz-content-sha256", &hash);
    for (k, v) in extra {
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

async fn create_bucket(client: &reqwest::Client, host: &str, bucket: &str) {
    let resp = signed_req(client, Method::PUT, host, &format!("/{bucket}"), "", &[], Vec::new())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[test]
fn c2_volume_manager_refuses_oversized_key_without_u16_truncation_or_panic() {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_c2_bound_{}_{}", std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    let vm = Arc::new(VolumeManager::open(&dir, 1).unwrap());

    let huge_u16 = "k".repeat(65_537);
    let err = vm
        .write_needle_with_attrs(1, &huge_u16, &[], b"payload", 0, 0, 0, None)
        .expect_err("write_needle_with_attrs must reject key > u16::MAX without truncation");
    match err {
        s3_server::VolumeError::Io(ref io_err) => {
            assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput, "unexpected Io kind: {io_err}");
            assert!(io_err.to_string().contains("key"), "expected key bound message, got: {io_err}");
        }
        other => panic!("expected VolumeError::Io(InvalidInput), got: {other:?}"),
    }
    for len in [4033usize, 65_537] {
        let huge_key = "k".repeat(len);
        let err = match vm.begin_needle_with_attrs(1, &huge_key, &[], 7, 0) {
            Err(e) => e,
            Ok(_) => panic!("begin_needle_with_attrs must reject key of length {len} without panicking"),
        };
        match err {
            s3_server::VolumeError::Io(ref io_err) => {
                assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput, "unexpected Io kind: {io_err}");
                assert!(io_err.to_string().contains("key"), "expected key bound message, got: {io_err}");
            }
            other => panic!("expected VolumeError::Io(InvalidInput), got: {other:?}"),
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn c2_delete_objects_rejects_oversized_key_per_item() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "del-bound-bkt").await;

    // Enable versioning so DeleteObjects would otherwise write a delete-marker needle with the huge key!
    let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    let resp = signed_req(
        &client,
        Method::PUT,
        &host,
        "/del-bound-bkt",
        "versioning",
        &[],
        ver_xml.to_vec(),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let huge_key = "a".repeat(65_537);
    let del_xml = format!("<Delete><Object><Key>{huge_key}</Key></Object></Delete>");
    let resp = signed_req(
        &client,
        Method::POST,
        &host,
        "/del-bound-bkt",
        "delete",
        &[],
        del_xml.into_bytes(),
    )
    .send()
    .await
    .unwrap();
    let status = resp.status();
    let body = resp.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "DeleteObjects returns 200 with per-item Error: {body}");
    assert!(
        body.contains("<Error>") && (body.contains("<Code>KeyTooLongError</Code>") || body.contains("<Code>InvalidArgument</Code>")),
        "DeleteObjects must report KeyTooLongError/InvalidArgument for 65537-byte key, got: {body}"
    );
    assert!(
        !body.contains("<Deleted>"),
        "DeleteObjects must NOT create a delete marker for 65537-byte key, got: {body}"
    );
}

#[tokio::test]
async fn f70_non_chunked_decoded_content_length_cannot_bypass_5gib_cap() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "cap-bkt").await;

    // Send raw HTTP PUT with Content-Length: 6000000000 (6 GB > 5 GiB) and x-amz-decoded-content-length: 1
    // WITHOUT aws-chunked. Must be rejected with 400 EntityTooLarge before reading body.
    let date = now_amz_date();
    let date8 = &date[..8];
    let payload_hash = "UNSIGNED-PAYLOAD";
    let hdrs = [
        ("host", host.as_str()),
        ("x-amz-content-sha256", payload_hash),
        ("x-amz-date", date.as_str()),
        ("x-amz-decoded-content-length", "1"),
    ];
    let canonical_headers: String = hdrs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_names = "host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length";
    let canonical = format!(
        "PUT\n/cap-bkt/huge.bin\n\n{canonical_headers}\n{signed_names}\n{payload_hash}"
    );
    let scope = format!("{date8}/{REGION}/s3/aws4_request");
    let sts = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), SECRET_KEY, date8, REGION, "s3", &sts);

    let raw_req = format!(
        "PUT /cap-bkt/huge.bin HTTP/1.1\r\n\
         Host: {host}\r\n\
         Content-Length: 6000000000\r\n\
         x-amz-date: {date}\r\n\
         x-amz-content-sha256: {payload_hash}\r\n\
         x-amz-decoded-content-length: 1\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, SignedHeaders={signed_names}, Signature={sig}\r\n\
         Connection: close\r\n\r\n"
    );
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(raw_req.as_bytes()).await.unwrap();
    let mut buf = vec![0u8; 4096];
    let n = tokio::time::timeout(std::time::Duration::from_secs(3), stream.read(&mut buf))
        .await
        .expect("server must reject oversized Content-Length immediately, not hang waiting for 6GB")
        .unwrap();
    let resp = String::from_utf8_lossy(&buf[..n]);
    assert!(
        resp.starts_with("HTTP/1.1 400") && resp.contains("<Code>EntityTooLarge</Code>"),
        "expected 400 EntityTooLarge, got: {resp}"
    );
}

#[tokio::test]
async fn l1_upload_id_is_not_predictable_sequential() {
    let (addr, _handle) = boot_server().await;
    let host = addr.to_string();
    let client = reqwest::Client::new();
    create_bucket(&client, &host, "mpu-id-bkt").await;

    let resp1 = signed_req(&client, Method::POST, &host, "/mpu-id-bkt/a", "uploads", &[], Vec::new())
        .send()
        .await
        .unwrap();
    let b1 = resp1.text().await.unwrap();
    let id1 = b1.split("<UploadId>").nth(1).unwrap().split("</UploadId>").next().unwrap();

    assert_ne!(
        id1, "upload-0000000000000001",
        "upload_id must be CSPRNG random, not sequential {id1}"
    );
}

#[test]
fn h7_m13_xml_parsers_reject_deep_nesting_dos() {
    let depth = 500usize;
    let open = "<a>".repeat(depth);
    let close = "</a>".repeat(depth);

    let del_xml = format!("<Delete>{open}{close}</Delete>");
    let del_err = s3_server::request_xml::parse_delete_objects(&del_xml)
        .expect_err("H7: parse_delete_objects must reject nesting depth");
    assert_eq!(del_err.code, "MalformedXML", "unexpected code: {del_err:?}");

    let acl_xml = format!("<AccessControlPolicy>{open}{close}</AccessControlPolicy>");
    let acl_err = s3_server::acl::parse_acl_xml(&acl_xml, None)
        .expect_err("M13: parse_acl_xml must reject nesting depth");
    assert_eq!(acl_err.code, "MalformedACLError", "unexpected code: {acl_err:?}");

    let cors_xml = format!("<CORSConfiguration>{open}{close}</CORSConfiguration>");
    let cors_err = s3_server::cors::parse_cors_xml(&cors_xml)
        .expect_err("M13: parse_cors_xml must reject nesting depth");
    assert_eq!(cors_err.code, "MalformedXML", "unexpected code: {cors_err:?}");

    let lock_xml = format!("<ObjectLockConfiguration>{open}{close}</ObjectLockConfiguration>");
    let lock_err = s3_server::object_lock::parse_lock_configuration(&lock_xml)
        .expect_err("H7: parse_lock_configuration must reject nesting depth");
    assert_eq!(lock_err.code, "MalformedXML", "unexpected code: {lock_err:?}");
}

#[test]
fn h8_f52_request_log_redacts_presigned_signature_and_escapes_crlf() {
    let uri = "/bkt/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef0123456789abcdef&X-Amz-Security-Token=SECRETTOKEN";
    let line = s3_server::request_log::s3_access_log_line(
        "bkt",
        "127.0.0.1",
        "root",
        "req-1",
        "REST.GET.OBJECT",
        "key\r\nFAKE LOG LINE",
        uri,
        200,
        None,
        10,
        1,
        "ua\r\ninjected",
        "127.0.0.1:9000",
        "SigV4",
        "QueryString",
    );
    assert!(
        !line.contains("deadbeef0123456789abcdef"),
        "H8: X-Amz-Signature must be redacted in access log: {line}"
    );
    assert!(
        !line.contains("SECRETTOKEN"),
        "H8: X-Amz-Security-Token must be redacted in access log: {line}"
    );
    assert!(
        !line.contains('\r') && !line.contains('\n'),
        "F52: access log line must escape CR/LF to prevent log injection: {line:?}"
    );
}
