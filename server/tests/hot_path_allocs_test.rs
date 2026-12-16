//! Regression tests for #558: verify zero/bounded per-request heap allocations
//! and exact output parity across SigV4, aws-chunked, HTTP dates, ETags, and request logs.

use hyper::header::{HeaderMap, HeaderValue};
use s3_server::auth::{authenticate_with, payload_hash_ok, AuthConfig, ChunkVerifier};
use s3_server::aws_chunked::ChunkedDecoder;
use s3_server::clock::{format_http_date, format_http_date_ms};
use s3_server::request_log::{json_escape, new_request_id, RequestRecord};
use s3_server::s3_api::{compute_md5, md5_to_etag_hex};
use s3_server::sigv4::{
    compute_sigv4_signature, format_iso8601_basic, parse_iso8601_epoch, verify_sigv4_signature,
    SigV4KeyCache,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct CountingAllocator;

thread_local! {
    static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
    static COUNTING: Cell<bool> = const { Cell::new(false) };
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        COUNTING.with(|c| {
            if c.get() {
                ALLOC_COUNT.with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        COUNTING.with(|c| {
            if c.get() {
                ALLOC_COUNT.with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

fn count_allocs<R>(f: impl FnOnce() -> R) -> (usize, R) {
    ALLOC_COUNT.with(|n| n.set(0));
    COUNTING.with(|c| c.set(true));
    let out = f();
    COUNTING.with(|c| c.set(false));
    let count = ALLOC_COUNT.with(|n| n.get());
    (count, out)
}

fn signed_put_headers(
    cache: &SigV4KeyCache,
    access_key: &str,
    secret_key: &str,
    path: &str,
    payload_hash: &str,
    amz_date: &str,
) -> HeaderMap {
    let date8 = &amz_date[..8];
    let host = "127.0.0.1:9000";
    let canonical = format!(
        "PUT\n{path}\n\nhost:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_hash}"
    );
    let digest = s3_server::auth::sha256_hex(canonical.as_bytes());
    let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{date8}/us-east-1/s3/aws4_request\n{digest}");
    let sig = compute_sigv4_signature(cache, secret_key, date8, "us-east-1", "s3", &sts);
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{date8}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}"
    );
    let mut headers = HeaderMap::new();
    headers.insert("host", HeaderValue::from_static(host));
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(payload_hash).unwrap(),
    );
    headers.insert("x-amz-date", HeaderValue::from_str(amz_date).unwrap());
    headers.insert("authorization", HeaderValue::from_str(&auth).unwrap());
    headers
}

#[test]
fn sigv4_key_cache_hit_allocates_zero() {
    let cache = SigV4KeyCache::new();
    let expected = cache.get_or_derive("minioadmin", "20261202", "us-east-1", "s3");
    let (allocs, got) =
        count_allocs(|| cache.get_or_derive("minioadmin", "20261202", "us-east-1", "s3"));
    assert_eq!(got, expected);
    assert_eq!(
        allocs, 0,
        "expected 0 heap allocations on SigV4KeyCache hit, got {allocs}"
    );
}

#[test]
fn sigv4_verify_signature_cache_hit_allocates_zero() {
    let cache = SigV4KeyCache::new();
    let sts = "AWS4-HMAC-SHA256\n20261202T120000Z\n20261202/us-east-1/s3/aws4_request\n0123456789abcdef";
    let expected = compute_sigv4_signature(&cache, "minioadmin", "20261202", "us-east-1", "s3", sts);
    let expected_upper = expected.to_ascii_uppercase();
    let (allocs, res) = count_allocs(|| {
        verify_sigv4_signature(
            &cache,
            "minioadmin",
            "20261202",
            "us-east-1",
            "s3",
            sts,
            &expected_upper,
        )
    });
    assert!(res.is_ok());
    assert_eq!(
        allocs, 0,
        "expected 0 heap allocations on verify_sigv4_signature cache hit, got {allocs}"
    );
}

#[test]
fn auth_authenticate_with_header_signed_allocates_zero() {
    let cache = SigV4KeyCache::new();
    let cfg = AuthConfig {
        credentials: Some(("minioadmin".into(), "minioadmin".into())),
        allow_anonymous: false,
    };
    let amz_date = "20261202T120000Z";
    let now_sec = parse_iso8601_epoch(amz_date).unwrap();
    let body = b"hello world payload for sigv4";
    let payload_hash = s3_server::auth::sha256_hex(body);
    let headers = signed_put_headers(
        &cache,
        "minioadmin",
        "minioadmin",
        "/bucket/key.dat",
        &payload_hash,
        amz_date,
    );

    // Warm key cache.
    authenticate_with(&cfg, None, &cache, "PUT", "/bucket/key.dat", "", &headers, now_sec)
        .expect("warmup auth succeeds");

    let (allocs, res) = count_allocs(|| {
        authenticate_with(
            &cfg,
            None,
            &cache,
            "PUT",
            "/bucket/key.dat",
            "",
            &headers,
            now_sec,
        )
    });
    assert!(res.is_ok());
    assert_eq!(
        allocs, 0,
        "expected 0 heap allocations on header-signed authenticate_with, got {allocs}"
    );

    let (hash_allocs, hash_ok) = count_allocs(|| payload_hash_ok(&headers, body));
    assert!(hash_ok);
    assert_eq!(
        hash_allocs, 0,
        "expected 0 heap allocations in payload_hash_ok, got {hash_allocs}"
    );
}

#[test]
fn aws_chunked_decode_and_verify_chunks_zero_alloc_steady_state() {
    let cache = SigV4KeyCache::new();
    let cfg = AuthConfig {
        credentials: Some(("minioadmin".into(), "minioadmin".into())),
        allow_anonymous: false,
    };
    let amz_date = "20261202T120000Z";
    let date8 = "20261202";
    let headers = signed_put_headers(
        &cache,
        "minioadmin",
        "minioadmin",
        "/bucket/stream.bin",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        amz_date,
    );
    let seed_sig = headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .split("Signature=")
        .nth(1)
        .unwrap()
        .to_string();

    let c1 = b"first chunk bytes";
    let c2 = b"second chunk bytes";
    let empty_sha = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    let sign_chunk = |prev: &str, data: &[u8]| {
        let data_sha = s3_server::auth::sha256_hex(data);
        let sts = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{date8}/us-east-1/s3/aws4_request\n{prev}\n{empty_sha}\n{data_sha}"
        );
        compute_sigv4_signature(&cache, "minioadmin", date8, "us-east-1", "s3", &sts)
    };
    let sig1 = sign_chunk(&seed_sig, c1);
    let sig2 = sign_chunk(&sig1, c2);
    let sig3 = sign_chunk(&sig2, b"");

    let mut wire_chunk1 = Vec::new();
    wire_chunk1.extend_from_slice(format!("{:x};chunk-signature={sig1}\r\n", c1.len()).as_bytes());
    wire_chunk1.extend_from_slice(c1);
    wire_chunk1.extend_from_slice(b"\r\n");

    let mut wire_chunk2 = Vec::new();
    wire_chunk2.extend_from_slice(format!("{:x};chunk-signature={sig2}\r\n", c2.len()).as_bytes());
    wire_chunk2.extend_from_slice(c2);
    wire_chunk2.extend_from_slice(b"\r\n");
    wire_chunk2.extend_from_slice(format!("0;chunk-signature={sig3}\r\n\r\n").as_bytes());

    let mut verifier = ChunkVerifier::for_request(&cfg, &headers).expect("chunk verifier");
    let mut out = Vec::with_capacity(64);
    let mut dec = ChunkedDecoder::with_check(|ev| verifier.check_event(&cache, ev));

    // Chunk 1 warms `line` and `sig_buf` buffers inside `ChunkedDecoder`.
    dec.push(&wire_chunk1, &mut |d| -> Result<(), ()> {
        out.extend_from_slice(d);
        Ok(())
    })
    .expect("chunk 1 ok");

    // Steady-state chunks (chunk 2 + final 0-size chunk) should allocate 0 times.
    let (allocs, res) = count_allocs(|| {
        dec.push(&wire_chunk2, &mut |d| -> Result<(), ()> {
            out.extend_from_slice(d);
            Ok(())
        })
    });
    res.expect("chunk 2 ok");
    dec.finish().expect("finish ok");
    assert_eq!(out, [c1.as_slice(), c2.as_slice()].concat());
    assert_eq!(
        allocs, 0,
        "expected 0 steady-state heap allocations in ChunkedDecoder + ChunkVerifier, got {allocs}"
    );
}

#[test]
fn request_record_to_json_single_alloc() {
    let rec = RequestRecord {
        request_id: "692E8A000000000000000001",
        method: "PUT",
        operation: "PutObject",
        bucket: "bench-bucket",
        key: "dir/obj_0001.bin",
        status: 200,
        bytes_in: 4096,
        bytes_out: 0,
        duration_us: 312,
        authz_reason: Some("allow:root"),
    };
    let (allocs, json) = count_allocs(|| rec.to_json());
    assert!(
        allocs <= 1,
        "expected at most 1 heap allocation in RequestRecord::to_json, got {allocs}"
    );
    let v: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
    assert_eq!(v["request_id"], "692E8A000000000000000001");
    assert_eq!(v["method"], "PUT");
    assert_eq!(v["operation"], "PutObject");
    assert_eq!(v["bucket"], "bench-bucket");
    assert_eq!(v["key"], "dir/obj_0001.bin");
    assert_eq!(v["status"], 200);
    assert_eq!(v["bytes_in"], 4096);
    assert_eq!(v["bytes_out"], 0);
    assert_eq!(v["duration_us"], 312);
    assert_eq!(v["authz_reason"], "allow:root");

    // Verify escaping parity.
    assert_eq!(json_escape("a\"b\\c\n\r\t\x01"), "a\\\"b\\\\c\\n\\r\\t\\u0001");
}

#[test]
fn formatters_and_auth_edge_cases_parity() {
    // md5_to_etag_hex & compute_md5
    assert_eq!(
        md5_to_etag_hex(0x0123456789abcdef, 0xfedcba9876543210),
        "0123456789abcdeffedcba9876543210"
    );
    let (hi, lo, hex, raw) = compute_md5(b"abc");
    assert_eq!(hex, "900150983cd24fb0d6963f7d28e17f72");
    assert_eq!(md5_to_etag_hex(hi, lo), hex);
    assert_eq!(&raw[0..8], &hi.to_be_bytes());
    assert_eq!(&raw[8..16], &lo.to_be_bytes());

    // HTTP date formatting across epoch, leap years, and ms rounding
    assert_eq!(format_http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
    assert_eq!(
        format_http_date(784_111_777 * 1_000_000_000),
        "Sun, 06 Nov 1994 08:49:37 GMT"
    );
    assert_eq!(
        format_http_date(951_782_400 * 1_000_000_000),
        "Tue, 29 Feb 2000 00:00:00 GMT"
    );
    assert_eq!(
        format_http_date_ms(1_764_676_800_123),
        format_http_date(1_764_676_800 * 1_000_000_000)
    );

    // ISO8601 round-trips and boundaries
    let samples = [
        0u64,
        69_638_400,     // 1972-03-17T00:00:00Z
        951_782_400,    // 2000-02-29T00:00:00Z (400-divisible leap year)
        1_709_164_800,  // 2024-02-29T00:00:00Z
        4_107_542_400,  // 2100-03-01T00:00:00Z (non-leap century)
        253_402_300_799, // 9999-12-31T23:59:59Z
    ];
    for &epoch in &samples {
        let iso = format_iso8601_basic(epoch).expect("valid year");
        assert_eq!(parse_iso8601_epoch(&iso), Some(epoch), "epoch {epoch} -> {iso}");
    }
    assert_eq!(parse_iso8601_epoch("20250229T000000Z"), None);
    assert_eq!(parse_iso8601_epoch("21000229T000000Z"), None);
    assert_eq!(parse_iso8601_epoch("19691231T235959Z"), None);

    // new_request_id: 24 uppercase hex digits
    let id1 = new_request_id();
    let id2 = new_request_id();
    assert_eq!(id1.len(), 24);
    assert_eq!(id2.len(), 24);
    assert!(id1.bytes().all(|b| matches!(b, b'0'..=b'9' | b'A'..=b'F')));
    assert_ne!(id1, id2);

    // Auth with whitespace trimming & HTAB preservation inside signed headers + Latin-1 header value
    let cache = SigV4KeyCache::new();
    let cfg = AuthConfig {
        credentials: Some(("ak".into(), "sk".into())),
        allow_anonymous: false,
    };
    let amz_date = "20261202T120000Z";
    let now_sec = parse_iso8601_epoch(amz_date).unwrap();
    let canonical = format!(
        "GET\n/b/k\np=a%20b&z=1\nhost:127.0.0.1:9000\nx-amz-content-sha256:UNSIGNED-PAYLOAD\nx-amz-date:{amz_date}\nx-meta:foo bar\tbaz\n\nhost;x-amz-content-sha256;x-amz-date;x-meta\nUNSIGNED-PAYLOAD"
    );
    let sts = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n20261202/us-east-1/s3/aws4_request\n{}",
        s3_server::auth::sha256_hex(canonical.as_bytes())
    );
    let sig = compute_sigv4_signature(&cache, "sk", "20261202", "us-east-1", "s3", &sts);
    let mut h = HeaderMap::new();
    h.insert("host", HeaderValue::from_static("127.0.0.1:9000"));
    h.insert("x-amz-content-sha256", HeaderValue::from_static("UNSIGNED-PAYLOAD"));
    h.insert("x-amz-date", HeaderValue::from_static(amz_date));
    h.insert("x-meta", HeaderValue::from_static("  foo   bar\tbaz  "));
    h.insert(
        "authorization",
        HeaderValue::from_str(&format!(
            "AWS4-HMAC-SHA256 Credential=ak/20261202/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-meta, Signature={sig}"
        ))
        .unwrap(),
    );
    assert!(authenticate_with(&cfg, None, &cache, "GET", "/b/k", "z=1&p=a+b", &h, now_sec).is_ok());
}
