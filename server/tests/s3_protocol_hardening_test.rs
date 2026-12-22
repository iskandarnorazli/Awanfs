//! #851: S3 protocol & handler correctness hardening tests:
//! - P0-06: aws-chunked trailing checksum verification + streamed PUT persisted checksum
//! - P0-07: CompleteMultipartUpload vs AbortMultipartUpload orphaned manifest needle prevention
//! - P0-08: CopyObject from unencrypted multipart source (plaintext MD5 ETag + strip multipart attrs)
//! - P0-09: CreateBucket / DeleteBucket buckets.manifest error propagation
//! - P1-12: UploadPart partNumber bounds & Content-MD5 validation

use reqwest::StatusCode;
use s3_server::checksum::{Checksum, ChecksumAlgorithm};
use s3_server::{
    compute_md5, start_s3_reactor, S3ServiceState, STREAM_PUT_MIN,
};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

fn temp_dir(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let d = std::env::temp_dir().join(format!(
        "awanfs_s3proto_{}_{}_{}",
        name,
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Frames `payload` as `STREAMING-UNSIGNED-PAYLOAD-TRAILER` aws-chunked with one trailing header.
fn frame_unsigned_chunked_with_trailer(payload: &[u8], trailer_name: &str, trailer_val: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 128);
    if !payload.is_empty() {
        out.extend_from_slice(format!("{:x}\r\n", payload.len()).as_bytes());
        out.extend_from_slice(payload);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"0\r\n");
    out.extend_from_slice(format!("{}:{}\r\n\r\n", trailer_name, trailer_val).as_bytes());
    out
}

fn compute_crc32c_b64(data: &[u8]) -> String {
    let mut c = Checksum::new(ChecksumAlgorithm::Crc32c);
    c.update(data);
    c.finish_base64()
}

/// P0-06: Corrupted trailing `x-amz-checksum-crc32c` in `STREAMING-UNSIGNED-PAYLOAD-TRAILER`
/// must return 400 BadDigest for BOTH buffered (<= 4 MiB) and streamed (> 4 MiB) PutObject
/// as well as UploadPart.
#[tokio::test]
async fn aws_chunked_trailing_checksum_verified_on_put_and_upload_part() {
    let dir = temp_dir("chunked_trailer");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/trailer-bkt", url)).send().await.unwrap().status(), StatusCode::OK);

    // 1. Buffered PUT (<= 4 MiB) with corrupted trailing x-amz-checksum-crc32c -> 400 BadDigest.
    let small_payload = b"hello-trailer-checksum-verification".to_vec();
    let wrong_crc = compute_crc32c_b64(b"different-payload");
    let framed_bad = frame_unsigned_chunked_with_trailer(&small_payload, "x-amz-checksum-crc32c", &wrong_crc);
    let res = c
        .put(format!("{}/trailer-bkt/small-bad", url))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", small_payload.len().to_string())
        .header("x-amz-trailer", "x-amz-checksum-crc32c")
        .body(framed_bad)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST, "buffered chunked PUT with wrong trailer CRC must return 400");
    let body = res.text().await.unwrap();
    assert!(body.contains("BadDigest"), "expected BadDigest XML, got: {}", body);

    // 2. Buffered PUT with valid trailing x-amz-checksum-crc32c -> 200 OK & persisted on HEAD.
    let good_crc = compute_crc32c_b64(&small_payload);
    let framed_good = frame_unsigned_chunked_with_trailer(&small_payload, "x-amz-checksum-crc32c", &good_crc);
    let res = c
        .put(format!("{}/trailer-bkt/small-good", url))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", small_payload.len().to_string())
        .header("x-amz-trailer", "x-amz-checksum-crc32c")
        .body(framed_good)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers().get("x-amz-checksum-crc32c").and_then(|v| v.to_str().ok()),
        Some(good_crc.as_str())
    );

    // 3. Streamed PUT (> 4 MiB) with corrupted trailing x-amz-checksum-crc32c -> 400 BadDigest.
    let big_len = (STREAM_PUT_MIN as usize) + 65_536;
    let big_payload = vec![0x5Au8; big_len];
    let framed_big_bad = frame_unsigned_chunked_with_trailer(&big_payload, "x-amz-checksum-crc32c", &wrong_crc);
    let res = c
        .put(format!("{}/trailer-bkt/big-bad", url))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", big_payload.len().to_string())
        .header("x-amz-trailer", "x-amz-checksum-crc32c")
        .body(framed_big_bad)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST, "streamed chunked PUT with wrong trailer CRC must return 400");
    let body = res.text().await.unwrap();
    assert!(body.contains("BadDigest"), "expected BadDigest XML on streamed PUT, got: {}", body);

    // 4. Buffered UploadPart with corrupted trailing x-amz-checksum-crc32c -> 400 BadDigest.
    let init = c
        .post(format!("{}/trailer-bkt/mp-key?uploads", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let uid = init.split("<UploadId>").nth(1).unwrap().split("</UploadId>").next().unwrap();
    let framed_part_bad = frame_unsigned_chunked_with_trailer(&small_payload, "x-amz-checksum-crc32c", &wrong_crc);
    let res = c
        .put(format!("{}/trailer-bkt/mp-key?partNumber=1&uploadId={}", url, uid))
        .header("content-encoding", "aws-chunked")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", small_payload.len().to_string())
        .header("x-amz-trailer", "x-amz-checksum-crc32c")
        .body(framed_part_bad)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST, "UploadPart with wrong trailer CRC must return 400");
    let body = res.text().await.unwrap();
    assert!(body.contains("BadDigest"), "expected BadDigest XML on UploadPart, got: {}", body);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-06: Streamed PutObject (> 4 MiB) with `x-amz-sdk-checksum-algorithm: CRC32C` (no pre-supplied
/// checksum header value) must persist TAG_CHECKSUM so subsequent HEAD (`x-amz-checksum-mode: ENABLED`)
/// and restarts still return the checksum.
#[tokio::test]
async fn streamed_put_persists_computed_checksum_across_head_and_restart() {
    let dir = temp_dir("stream_cksum_persist");
    let big_len = (STREAM_PUT_MIN as usize) + 65_536;
    let big_payload = vec![0x3Cu8; big_len];
    let expected_crc = compute_crc32c_b64(&big_payload);

    {
        let state = Arc::new(S3ServiceState::with_data_dir(&dir));
        let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let url = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(c.put(format!("{}/cksum-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
        let put = c
            .put(format!("{}/cksum-bkt/big.bin", url))
            .header("x-amz-sdk-checksum-algorithm", "CRC32C")
            .body(big_payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);
        assert_eq!(
            put.headers().get("x-amz-checksum-crc32c").and_then(|v| v.to_str().ok()),
            Some(expected_crc.as_str())
        );

        let head = c
            .head(format!("{}/cksum-bkt/big.bin", url))
            .header("x-amz-checksum-mode", "ENABLED")
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(
            head.headers().get("x-amz-checksum-crc32c").and_then(|v| v.to_str().ok()),
            Some(expected_crc.as_str()),
            "HEAD after streamed PUT must return persisted CRC32C checksum"
        );

        handle.shutdown();
        state.sync_all_volumes().unwrap();
    }

    // Reopen after restart and confirm checksum survived recovery.
    {
        let state = Arc::new(S3ServiceState::with_data_dir(&dir));
        let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let url = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();
        let head = c
            .head(format!("{}/cksum-bkt/big.bin", url))
            .header("x-amz-checksum-mode", "ENABLED")
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(
            head.headers().get("x-amz-checksum-crc32c").and_then(|v| v.to_str().ok()),
            Some(expected_crc.as_str()),
            "HEAD after restart must return persisted CRC32C checksum"
        );
        handle.shutdown();
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-07: Racing CompleteMultipartUpload against AbortMultipartUpload must never return 404
/// while leaving an orphaned durable AWNMPU1 manifest needle that replays on restart.
#[tokio::test]
async fn complete_vs_abort_multipart_never_leaves_orphaned_manifest_needle() {
    let dir = temp_dir("mpu_abort_race");
    {
        let state = Arc::new(S3ServiceState::with_data_dir(&dir));
        state.multipart.enforce_min_part_size.store(false, Ordering::Relaxed);
        let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let url = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(c.put(format!("{}/race-bkt", url)).send().await.unwrap().status(), StatusCode::OK);

        // Run 20 concurrent Complete vs Abort races on distinct keys.
        let mut aborted_keys = Vec::new();
        for i in 0..20 {
            let key = format!("race-key-{}", i);
            let init = c
                .post(format!("{}/race-bkt/{}?uploads", url, key))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            let uid = init.split("<UploadId>").nth(1).unwrap().split("</UploadId>").next().unwrap().to_string();
            let p1 = c
                .put(format!("{}/race-bkt/{}?partNumber=1&uploadId={}", url, key, uid))
                .body("part-one-bytes")
                .send()
                .await
                .unwrap();
            assert_eq!(p1.status(), StatusCode::OK);
            let etag = p1.headers().get("etag").unwrap().to_str().unwrap().to_string();
            let xml = format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
                etag
            );

            let c1 = c.clone();
            let c2 = c.clone();
            let comp_url = format!("{}/race-bkt/{}?uploadId={}", url, key, uid);
            let abort_url = comp_url.clone();
            let (comp_res, abort_res) = tokio::join!(
                async move { c1.post(comp_url).body(xml).send().await.unwrap().status() },
                async move { c2.delete(abort_url).send().await.unwrap().status() },
            );

            // If Complete did not succeed (404), the key must NOT exist now OR after restart!
            if comp_res != StatusCode::OK {
                assert_eq!(abort_res, StatusCode::NO_CONTENT);
                let live_get = c.get(format!("{}/race-bkt/{}", url, key)).send().await.unwrap().status();
                assert_eq!(live_get, StatusCode::NOT_FOUND);
                aborted_keys.push(key);
            }
        }
        handle.shutdown();
        state.sync_all_volumes().unwrap();

        // Reopen and verify NO aborted key resurrected as an orphaned AWNMPU1 manifest.
        let state2 = Arc::new(S3ServiceState::with_data_dir(&dir));
        let handle2 = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state2))
            .await
            .unwrap();
        let url2 = format!("http://{}", handle2.local_addr);
        for key in &aborted_keys {
            let get = c.get(format!("{}/race-bkt/{}", url2, key)).send().await.unwrap().status();
            assert_eq!(
                get,
                StatusCode::NOT_FOUND,
                "aborted multipart key {} resurrected as an orphaned manifest needle on restart!",
                key
            );
        }
        handle2.shutdown();
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-08: CopyObject from an unencrypted multipart source (both <= 4 MiB and > 4 MiB) must
/// produce the single-part plaintext MD5 ETag and strip multipart TAG_PART_SIZES / COMPOSITE checksum.
#[tokio::test]
async fn copy_object_from_unencrypted_multipart_computes_plaintext_md5_and_strips_mp_attrs() {
    let dir = temp_dir("copy_mp_etag");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    state.multipart.enforce_min_part_size.store(false, Ordering::Relaxed);
    let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/cp-mp-bkt", url)).send().await.unwrap().status(), StatusCode::OK);

    // Helper: create a 2-part multipart object and CopyObject it to `dst_key`.
    for (src_key, dst_key, part_size) in [
        ("src-small", "dst-small", 1024usize),
        ("src-big", "dst-big", (STREAM_PUT_MIN as usize) / 2 + 65_536),
    ] {
        let p1_data = vec![b'A'; part_size];
        let p2_data = vec![b'B'; part_size];
        let mut combined = Vec::with_capacity(part_size * 2);
        combined.extend_from_slice(&p1_data);
        combined.extend_from_slice(&p2_data);
        let (_, _, expected_md5_hex, _) = compute_md5(&combined);
        let expected_etag = format!("\"{}\"", expected_md5_hex);

        let init = c
            .post(format!("{}/cp-mp-bkt/{}?uploads", url, src_key))
            .header("x-amz-checksum-algorithm", "CRC32C")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let uid = init.split("<UploadId>").nth(1).unwrap().split("</UploadId>").next().unwrap().to_string();

        let r1 = c
            .put(format!("{}/cp-mp-bkt/{}?partNumber=1&uploadId={}", url, src_key, uid))
            .header("x-amz-sdk-checksum-algorithm", "CRC32C")
            .body(p1_data)
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        let e1 = r1.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let ck1 = r1.headers().get("x-amz-checksum-crc32c").unwrap().to_str().unwrap().to_string();

        let r2 = c
            .put(format!("{}/cp-mp-bkt/{}?partNumber=2&uploadId={}", url, src_key, uid))
            .header("x-amz-sdk-checksum-algorithm", "CRC32C")
            .body(p2_data)
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let e2 = r2.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let ck2 = r2.headers().get("x-amz-checksum-crc32c").unwrap().to_str().unwrap().to_string();

        let comp_xml = format!(
            "<CompleteMultipartUpload>\
             <Part><PartNumber>1</PartNumber><ETag>{}</ETag><ChecksumCRC32C>{}</ChecksumCRC32C></Part>\
             <Part><PartNumber>2</PartNumber><ETag>{}</ETag><ChecksumCRC32C>{}</ChecksumCRC32C></Part>\
             </CompleteMultipartUpload>",
            e1, ck1, e2, ck2
        );
        let comp = c
            .post(format!("{}/cp-mp-bkt/{}?uploadId={}", url, src_key, uid))
            .body(comp_xml)
            .send()
            .await
            .unwrap();
        assert_eq!(comp.status(), StatusCode::OK);

        // CopyObject to single-part destination.
        let cp = c
            .put(format!("{}/cp-mp-bkt/{}", url, dst_key))
            .header("x-amz-copy-source", format!("/cp-mp-bkt/{}", src_key))
            .send()
            .await
            .unwrap();
        assert_eq!(cp.status(), StatusCode::OK);
        let cp_body = cp.text().await.unwrap();
        assert!(
            cp_body.contains(&expected_md5_hex),
            "CopyObject {} XML must contain plaintext MD5 {}, got: {}",
            dst_key,
            expected_md5_hex,
            cp_body
        );

        let head = c
            .head(format!("{}/cp-mp-bkt/{}", url, dst_key))
            .header("x-amz-checksum-mode", "ENABLED")
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(
            head.headers().get("etag").and_then(|v| v.to_str().ok()),
            Some(expected_etag.as_str()),
            "HEAD {} ETag must equal single-part plaintext MD5",
            dst_key
        );
        assert!(
            head.headers().get("x-amz-mp-parts-count").is_none(),
            "single-part copy {} must not leak x-amz-mp-parts-count",
            dst_key
        );
        assert!(
            head.headers().get("x-amz-checksum-type").and_then(|v| v.to_str().ok()) != Some("COMPOSITE"),
            "single-part copy {} must not leak COMPOSITE checksum type",
            dst_key
        );
    }

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-09: CreateBucket and DeleteBucket must return 500 InternalError (not 200/204) and keep
/// in-memory state consistent when `buckets.manifest` cannot be written.
#[tokio::test]
async fn create_and_delete_bucket_propagate_buckets_manifest_errors() {
    let dir = temp_dir("manifest_err");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    // Create one bucket normally so we can also test DeleteBucket failure.
    assert_eq!(c.put(format!("{}/existing-bkt", url)).send().await.unwrap().status(), StatusCode::OK);

    // Replace `buckets.manifest` with a directory so OpenOptions::open(manifest_path) fails with an I/O error
    // on both Linux and Windows (regardless of root/admin privileges).
    let manifest_path = dir.join("buckets.manifest");
    std::fs::remove_file(&manifest_path).unwrap();
    std::fs::create_dir(&manifest_path).unwrap();

    // 1. CreateBucket must fail with 500 InternalError and roll back in-memory state.
    let cr = c.put(format!("{}/fail-create-bkt", url)).send().await.unwrap();
    assert_eq!(
        cr.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "CreateBucket must return 500 when buckets.manifest write fails"
    );
    assert_eq!(
        state.engine.read().lookup_bucket("fail-create-bkt").err(),
        Some(s3_server::meta_index::ERR_BUCKET_NOT_FOUND),
        "CreateBucket failure must roll back in-memory engine bucket"
    );

    // 2. DeleteBucket must fail with 500 InternalError and keep existing-bkt intact in memory.
    let del = c.delete(format!("{}/existing-bkt", url)).send().await.unwrap();
    assert_eq!(
        del.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "DeleteBucket must return 500 when buckets.manifest write fails"
    );
    assert!(
        state.engine.read().lookup_bucket("existing-bkt").is_ok(),
        "DeleteBucket failure must not drop bucket from in-memory engine"
    );

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// P1-12: UploadPart rejects partNumber outside 1..=10000 and verifies Content-MD5.
#[tokio::test]
async fn upload_part_validates_part_number_bounds_and_content_md5() {
    let dir = temp_dir("up_part_validate");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor("127.0.0.1:0".parse::<SocketAddr>().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/part-val-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    let init = c
        .post(format!("{}/part-val-bkt/obj?uploads", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let uid = init.split("<UploadId>").nth(1).unwrap().split("</UploadId>").next().unwrap().to_string();

    for bad_part in [0u32, 10_001u32] {
        let r = c
            .put(format!("{}/part-val-bkt/obj?partNumber={}&uploadId={}", url, bad_part, uid))
            .body("data")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "partNumber={} must return 400", bad_part);
        let xml = r.text().await.unwrap();
        assert!(xml.contains("InvalidArgument"), "expected InvalidArgument for partNumber={}, got: {}", bad_part, xml);
    }

    // Mismatched Content-MD5 -> 400 BadDigest.
    let r = c
        .put(format!("{}/part-val-bkt/obj?partNumber=1&uploadId={}", url, uid))
        .header("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==")
        .body("real-part-data")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST, "UploadPart with wrong Content-MD5 must return 400");
    let xml = r.text().await.unwrap();
    assert!(xml.contains("BadDigest"), "expected BadDigest for wrong Content-MD5, got: {}", xml);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-07 (deterministic unit test): Holding `try_claim_complete` blocks concurrent `abort_upload`
/// and duplicate `try_claim_complete`, and releasing on drop restores abortability.
#[test]
fn complete_claim_mutually_excludes_abort_and_duplicate_complete() {
    let dir = temp_dir("claim_excl");
    let mgr = s3_server::MultipartManager::with_staging_dir(dir.join(".staging"));
    let uid = mgr.create_upload("bkt", 1, "k").unwrap();

    {
        let claim = mgr.try_claim_complete(&uid).expect("first claim succeeds");
        assert_eq!(
            mgr.abort_upload(&uid),
            Err("NoSuchUpload"),
            "abort_upload must be blocked while CompleteClaim is held"
        );
        assert!(
            matches!(mgr.try_claim_complete(&uid), Err("NoSuchUpload")),
            "duplicate try_claim_complete must be blocked while CompleteClaim is held"
        );
        drop(claim); // Simulate pre-write failure: claim releases cleanly.
    }

    // After pre-write failure drop, abort succeeds cleanly.
    mgr.abort_upload(&uid).expect("abort succeeds after claim dropped without commit");
    assert!(
        matches!(mgr.try_claim_complete(&uid), Err("NoSuchUpload")),
        "claim after abort must return NoSuchUpload"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
