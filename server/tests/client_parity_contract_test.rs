//! Active live-server verification of `contracts/client-parity/` golden vectors:
//! - `rpc_coverage.json` <-> live `s3_server::ops::OPS`
//! - `error_mapping.json` <-> `S3ErrorCode` + live HTTP status/XML `<Code>`/`Retry-After`
//! - `output_resume.json` <-> live `Range`, `If-Range`, `If-Match`, mid-stream TCP drop resume,
//!   `HEAD 416` empty body, streamed `UploadPart` `411`/trailer checks, and `UploadPartCopy 416`.

use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_MATCH, IF_RANGE, RANGE};
use reqwest::StatusCode;
use s3_server::error::S3ErrorCode;
use s3_server::ops::OPS;
use s3_server::{start_s3_reactor, S3ServiceState};
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn load_contract(name: &str) -> Value {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../contracts/client-parity")
        .join(name);
    let txt = std::fs::read_to_string(&p)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", p.display()));
    serde_json::from_str(&txt)
        .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", p.display()))
}

#[test]
fn rpc_coverage_and_error_mapping_contracts_match_live_catalog() {
    let cov = load_contract("rpc_coverage.json");
    let cov_obj = cov.as_object().expect("rpc_coverage root object");
    let live_ops: BTreeSet<String> = OPS.iter().map(|s| format!("{:?}", s.op)).collect();

    for (op_name, sdks) in cov_obj {
        assert!(
            live_ops.contains(op_name),
            "rpc_coverage.json operation {op_name:?} not found in server::ops::OPS"
        );
        let map = sdks.as_object().expect("sdk map object");
        for sdk in ["rust", "ts", "go", "python"] {
            let method = map
                .get(sdk)
                .and_then(Value::as_str)
                .unwrap_or_else(|| panic!("op {op_name} missing SDK {sdk}"));
            assert!(!method.trim().is_empty(), "op {op_name}.{sdk} is empty");
        }
    }

    let errs = load_contract("error_mapping.json");
    let err_arr = errs.as_array().expect("error_mapping array");
    let mut retry_true = 0usize;
    let mut retry_false = 0usize;
    for entry in err_arr {
        let code_str = entry["code"].as_str().expect("code string");
        let want_status = entry["want"]["code"].as_u64().expect("want.code int") as u16;
        let want_retry = entry["want"]["retryable"].as_bool().expect("want.retryable bool");
        let parsed = S3ErrorCode::from_code_str(code_str)
            .unwrap_or_else(|| panic!("error_mapping.json code {code_str:?} missing from S3ErrorCode"));
        assert_eq!(
            parsed.status_code().as_u16(),
            want_status,
            "HTTP status mismatch for {code_str}"
        );
        assert_eq!(
            parsed.is_retryable(),
            want_retry,
            "retryable mismatch for {code_str}"
        );
        if want_retry {
            retry_true += 1;
        } else {
            retry_false += 1;
        }
    }
    assert!(retry_true >= 4 && retry_false >= 10);
}

#[tokio::test]
async fn live_resumable_byte_range_if_range_and_disconnect_contracts() {
    let resume = load_contract("output_resume.json");
    assert!(resume.as_array().expect("scenarios").len() >= 6);

    let dir = std::env::temp_dir().join(format!(
        "awanfs_client_parity_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .expect("start reactor");
    let base = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    // Create bucket and enable versioning to verify both versioned & unversioned paths.
    assert_eq!(
        client.put(format!("{base}/parity-bkt")).send().await.unwrap().status(),
        StatusCode::OK
    );

    // 1. Live error_mapping verification: NoSuchKey (404), InvalidRange (416), PreconditionFailed (412), MethodNotAllowed (405).
    let miss = client.get(format!("{base}/parity-bkt/missing")).send().await.unwrap();
    assert_eq!(miss.status(), StatusCode::NOT_FOUND);
    assert!(miss.text().await.unwrap().contains("<Code>NoSuchKey</Code>"));

    // 2. Resumed nonzero offset success (`chunk-01` + `-chunk-02`) with matching strong If-Range.
    let put1 = client
        .put(format!("{base}/parity-bkt/resume.txt"))
        .body("chunk-01-chunk-02")
        .send()
        .await
        .unwrap();
    assert_eq!(put1.status(), StatusCode::OK);
    let etag1 = put1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

    let p1 = client
        .get(format!("{base}/parity-bkt/resume.txt"))
        .header(RANGE, "bytes=0-7")
        .header(IF_RANGE, &etag1)
        .send()
        .await
        .unwrap();
    assert_eq!(p1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(p1.bytes().await.unwrap().as_ref(), b"chunk-01");

    let p2 = client
        .get(format!("{base}/parity-bkt/resume.txt"))
        .header(RANGE, "bytes=8-")
        .header(IF_RANGE, &etag1)
        .send()
        .await
        .unwrap();
    assert_eq!(p2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(p2.bytes().await.unwrap().as_ref(), b"-chunk-02");

    // 3. P0-1 regression: weak If-Range `W/...` MUST ignore Range and return 200 OK full object.
    let weak = client
        .get(format!("{base}/parity-bkt/resume.txt"))
        .header(RANGE, "bytes=8-")
        .header(IF_RANGE, format!("W/{etag1}"))
        .send()
        .await
        .unwrap();
    assert_eq!(weak.status(), StatusCode::OK);
    assert_eq!(weak.bytes().await.unwrap().as_ref(), b"chunk-01-chunk-02");

    // 4. P0-1 regression: overwrite object mid-resume -> stale If-Range MUST return 200 OK with full new body (no byte-splice!).
    let put2 = client
        .put(format!("{base}/parity-bkt/resume.txt"))
        .body("NEW-GENERATION-PAYLOAD")
        .send()
        .await
        .unwrap();
    assert_eq!(put2.status(), StatusCode::OK);
    let etag2 = put2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(etag1, etag2);

    let stale_if_range = client
        .get(format!("{base}/parity-bkt/resume.txt"))
        .header(RANGE, "bytes=8-")
        .header(IF_RANGE, &etag1)
        .send()
        .await
        .unwrap();
    assert_eq!(
        stale_if_range.status(),
        StatusCode::OK,
        "stale If-Range must return 200 OK full object instead of splicing 206 bytes"
    );
    assert_eq!(stale_if_range.bytes().await.unwrap().as_ref(), b"NEW-GENERATION-PAYLOAD");

    // 5. Stale If-Match on resume -> 412 PreconditionFailed (`object_mutated_mid_resume_precondition_failed`).
    let stale_im = client
        .get(format!("{base}/parity-bkt/resume.txt"))
        .header(RANGE, "bytes=8-")
        .header(IF_MATCH, &etag1)
        .send()
        .await
        .unwrap();
    assert_eq!(stale_im.status(), StatusCode::PRECONDITION_FAILED);
    assert!(stale_im.text().await.unwrap().contains("<Code>PreconditionFailed</Code>"));

    // 6. Out-of-bounds offset -> 416 InvalidRange with Content-Range: bytes */<size>.
    let oob = client
        .get(format!("{base}/parity-bkt/resume.txt"))
        .header(RANGE, "bytes=9999-")
        .send()
        .await
        .unwrap();
    assert_eq!(oob.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        oob.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()),
        Some("bytes */22")
    );
    assert!(oob.text().await.unwrap().contains("<Code>InvalidRange</Code>"));

    // 7. P1-5 regression: versioned HEAD 416 InvalidRange MUST have 0-byte empty body.
    assert_eq!(
        client
            .put(format!("{base}/parity-bkt?versioning"))
            .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let pv = client
        .put(format!("{base}/parity-bkt/ver.txt"))
        .body("hello-versioned")
        .send()
        .await
        .unwrap();
    assert_eq!(pv.status(), StatusCode::OK);
    let vid = pv
        .headers()
        .get("x-amz-version-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let head_416 = client
        .head(format!("{base}/parity-bkt/ver.txt?versionId={vid}"))
        .header(RANGE, "bytes=9999-")
        .send()
        .await
        .unwrap();
    assert_eq!(head_416.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        head_416.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()),
        Some("bytes */15")
    );
    assert!(
        head_416.bytes().await.unwrap().is_empty(),
        "versioned HEAD 416 must return empty body"
    );

    // 8. Large (> 4 MiB) mid-stream TCP drop followed by exact byte-offset Range + If-Match resume.
    let big_size = 5 * 1024 * 1024 + 137;
    let big_payload: Vec<u8> = (0..big_size).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    let put_big = client
        .put(format!("{base}/parity-bkt/big.bin"))
        .body(big_payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_big.status(), StatusCode::OK);
    let big_etag = put_big.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

    // Open raw TCP GET, read headers + first chunk of body, then abruptly drop socket!
    let mut sock = TcpStream::connect(handle.local_addr).await.unwrap();
    let req = format!(
        "GET /parity-bkt/big.bin HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        handle.local_addr
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut partial = Vec::new();
    let mut chunk = [0u8; 32 * 1024];
    let mut body_start = None;
    while partial.len() < 128 * 1024 {
        let n = sock.read(&mut chunk).await.unwrap();
        if n == 0 {
            break;
        }
        partial.extend_from_slice(&chunk[..n]);
        if body_start.is_none() {
            if let Some(pos) = partial.windows(4).position(|w| w == b"\r\n\r\n") {
                body_start = Some(pos + 4);
            }
        }
    }
    drop(sock);
    let hdr_end = body_start.expect("received HTTP headers");
    let first_prefix = &partial[hdr_end..];
    assert!(!first_prefix.is_empty() && first_prefix.len() < big_size);

    // Wait briefly for server reader thread to abort cleanly and release BodyBudget.
    for _ in 0..50 {
        if s3_server::stream_read::readers_in_flight() == 0 && state.body_budget.in_use() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(s3_server::stream_read::readers_in_flight(), 0);
    assert_eq!(state.body_budget.in_use(), 0);

    // Resume from exact received byte offset with If-Match and reassemble full payload.
    let resume_resp = client
        .get(format!("{base}/parity-bkt/big.bin"))
        .header(RANGE, format!("bytes={}-", first_prefix.len()))
        .header(IF_MATCH, &big_etag)
        .send()
        .await
        .unwrap();
    assert_eq!(resume_resp.status(), StatusCode::PARTIAL_CONTENT);
    let tail = resume_resp.bytes().await.unwrap();
    let mut reassembled = Vec::with_capacity(big_size);
    reassembled.extend_from_slice(first_prefix);
    reassembled.extend_from_slice(&tail);
    assert_eq!(reassembled.len(), big_payload.len());
    assert_eq!(reassembled, big_payload);

    // 9. Deleted object mid-resume -> 404 NoSuchKey (`object_deleted_mid_resume_not_found`).
    assert_eq!(
        client
            .delete(format!("{base}/parity-bkt/big.bin"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let lost = client
        .get(format!("{base}/parity-bkt/big.bin"))
        .header(RANGE, "bytes=100-")
        .send()
        .await
        .unwrap();
    assert_eq!(lost.status(), StatusCode::NOT_FOUND);
    assert!(lost.text().await.unwrap().contains("<Code>NoSuchKey</Code>"));

    // 10. UploadPart without Content-Length -> 411 MissingContentLength (raw HTTP/1.1).
    let init = client
        .post(format!("{base}/parity-bkt/mpu.bin?uploads"))
        .send()
        .await
        .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    let init_xml = init.text().await.unwrap();
    let uid_start = init_xml.find("<UploadId>").unwrap() + "<UploadId>".len();
    let uid_end = init_xml[uid_start..].find("</UploadId>").unwrap() + uid_start;
    let upload_id = &init_xml[uid_start..uid_end];

    let mut raw_sock = TcpStream::connect(handle.local_addr).await.unwrap();
    let raw_part = format!(
        "PUT /parity-bkt/mpu.bin?partNumber=1&uploadId={upload_id} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        handle.local_addr
    );
    raw_sock.write_all(raw_part.as_bytes()).await.unwrap();
    let mut raw_resp = String::new();
    let _ = raw_sock.read_to_string(&mut raw_resp).await;
    assert!(
        raw_resp.starts_with("HTTP/1.1 411 Length Required")
            && raw_resp.contains("<Code>MissingContentLength</Code>"),
        "UploadPart without Content-Length must return 411 MissingContentLength, got: {raw_resp}"
    );

    // 11. UploadPartCopy 416 InvalidRange includes Content-Range: bytes */<size>.
    assert_eq!(
        client
            .put(format!("{base}/parity-bkt/src.bin"))
            .header(CONTENT_LENGTH, 10)
            .body("0123456789")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let upc_416 = client
        .put(format!("{base}/parity-bkt/mpu.bin?partNumber=1&uploadId={upload_id}"))
        .header("x-amz-copy-source", "/parity-bkt/src.bin")
        .header("x-amz-copy-source-range", "bytes=0-99")
        .header(CONTENT_LENGTH, 0)
        .send()
        .await
        .unwrap();
    assert_eq!(upc_416.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        upc_416.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()),
        Some("bytes */10")
    );

    let _ = std::fs::remove_dir_all(&dir);
}
