//! Seeded adversarial HTTP/1.1 and HTTP/2 test suite against the live reactor (#629).
//!
//! Sends deterministic malformed and adversarial HTTP/1.1 and HTTP/2 requests through
//! `start_s3_reactor` to `handle_s3_request` and verifies:
//! 1. Zero panics on any thread (via a process-wide panic hook).
//! 2. Server stays live (`GET /_awanfs/health/live` returns `200`) after every 100 cases.
//! 3. Zero cross-tenant leaks: Account A's secret object marker never appears in any
//!    response to requests signed by Account B or unsigned.
//! 4. Every response is complete and has status `400..=599` (or `200..=299` only when
//!    marked valid by the generator), or for HTTP/2 connection-level frame violations,
//!    a valid HTTP/2 `GOAWAY` or `RST_STREAM` frame.
//!
//! Mutation families (2,000 HTTP/1.1 cases + 500 HTTP/2 cases by default):
//! 1. `http1_duplicate_conflicting_content_length` (250 cases)
//! 2. `http1_content_length_and_transfer_encoding_chunked` (250 cases)
//! 3. `http1_bad_chunk_sizes` (250 cases)
//! 4. `http1_aws_chunked_wrong_signatures` (250 cases)
//! 5. `http1_oversized_and_non_utf8_headers` (250 cases)
//! 6. `http1_duplicate_host` (250 cases)
//! 7. `http1_path_traversal_and_percent_encoding` (250 cases)
//! 8. `http1_truncated_bodies` (250 cases)
//! 9. `http2_bad_frame_lengths` (170 cases)
//! 10. `http2_unknown_frame_types` (165 cases)
//! 11. `http2_continuation_floods` (165 cases)

use s3_server::authz::BucketOwnership;
use s3_server::clock::ManualClock;
use s3_server::iam::ReloadingIam;
use s3_server::{
    compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
    ServerHandle, SigV4KeyCache,
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;

const AK_A: &str = "AKROOT629ADV0000000";
const SK_A: &str = "root-secret-629-adv-000000000000000";
const AK_B: &str = "AKACCTB629ADV000000";
const SK_B: &str = "acctb-secret-629-adv-000000000000000";

const BUCKET_A: &str = "adv-bucket-a";
const SECRET_KEY: &str = "secret.txt";
const BUCKET_B: &str = "adv-bucket-b";
const SECRET_MARKER: &[u8] = b"AWANFS_ADV629_CONFIDENTIAL_MARKER_9f8e7d6c5b4a3210";

const FIXED_HOST: &str = "localhost";
const FIXED_DATE: &str = "20261203T120000Z";
const FIXED_DATE8: &str = "20261203";
// 2026-12-03T12:00:00Z in seconds since Unix epoch.
const FIXED_EPOCH_SECS: u64 = 1_796_299_200;

const BASE_SEED: u64 = 0x0629_2026_A11F_5001;
const BATCH_HEALTH_INTERVAL: usize = 100;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

const EXPECTED_FIRST_100_SHA256: &str =
    "241e1cd7e3945d9161164576116bce1bb976f5b90421207c8a4dfb0fc9817dba";

static PANIC_HOOK_INIT: Once = Once::new();
static PANIC_COUNT: AtomicUsize = AtomicUsize::new(0);
static PANIC_LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn install_panic_hook() {
    PANIC_HOOK_INIT.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let is_test_assert = info
                .location()
                .is_some_and(|l| l.file().ends_with("http_adversarial_test.rs"));
            if !is_test_assert {
                PANIC_COUNT.fetch_add(1, Ordering::SeqCst);
                let thread = std::thread::current();
                let tname = thread.name().unwrap_or("<unnamed>");
                let msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
                    (*s).to_string()
                } else if let Some(s) = info.payload().downcast_ref::<String>() {
                    s.clone()
                } else {
                    "<non-string panic payload>".to_string()
                };
                let loc = info
                    .location()
                    .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
                    .unwrap_or_else(|| "<unknown>".to_string());
                if let Ok(mut logs) = PANIC_LOGS.lock() {
                    if logs.len() < 32 {
                        logs.push(format!("thread={} loc={} msg={}", tname, loc, msg));
                    }
                }
            }
            prev(info);
        }));
    });
}

fn assert_no_panics(context: &str) {
    let count = PANIC_COUNT.load(Ordering::SeqCst);
    if count > 0 {
        let details = PANIC_LOGS
            .lock()
            .map(|g| g.join("\n  "))
            .unwrap_or_default();
        panic!(
            "panic hook detected {} panic(s) ({}):\n  {}",
            count, context, details
        );
    }
}

#[derive(Clone, Copy)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() % (upper as u64)) as usize
    }

    fn gen_bool(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }

    fn pick<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
        &slice[self.gen_range(slice.len())]
    }

    fn gen_bytes(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let v = self.next_u64().to_le_bytes();
            let take = (len - out.len()).min(8);
            out.extend_from_slice(&v[..take]);
        }
        out
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    DuplicateContentLength,
    ContentLengthAndChunked,
    BadChunkSizes,
    AwsChunkedWrongSig,
    OversizedAndNonUtf8Headers,
    DuplicateHost,
    PathTraversalAndPercentEncoding,
    TruncatedBodies,
    Http2BadFrameLengths,
    Http2UnknownFrameTypes,
    Http2ContinuationFloods,
}

impl Family {
    const ALL: [Family; 11] = [
        Family::DuplicateContentLength,
        Family::ContentLengthAndChunked,
        Family::BadChunkSizes,
        Family::AwsChunkedWrongSig,
        Family::OversizedAndNonUtf8Headers,
        Family::DuplicateHost,
        Family::PathTraversalAndPercentEncoding,
        Family::TruncatedBodies,
        Family::Http2BadFrameLengths,
        Family::Http2UnknownFrameTypes,
        Family::Http2ContinuationFloods,
    ];

    fn name(self) -> &'static str {
        match self {
            Family::DuplicateContentLength => "http1_duplicate_conflicting_content_length",
            Family::ContentLengthAndChunked => "http1_content_length_and_transfer_encoding_chunked",
            Family::BadChunkSizes => "http1_bad_chunk_sizes",
            Family::AwsChunkedWrongSig => "http1_aws_chunked_wrong_signatures",
            Family::OversizedAndNonUtf8Headers => "http1_oversized_and_non_utf8_headers",
            Family::DuplicateHost => "http1_duplicate_host",
            Family::PathTraversalAndPercentEncoding => "http1_path_traversal_and_percent_encoding",
            Family::TruncatedBodies => "http1_truncated_bodies",
            Family::Http2BadFrameLengths => "http2_bad_frame_lengths",
            Family::Http2UnknownFrameTypes => "http2_unknown_frame_types",
            Family::Http2ContinuationFloods => "http2_continuation_floods",
        }
    }

    fn count(self) -> usize {
        match self {
            Family::DuplicateContentLength
            | Family::ContentLengthAndChunked
            | Family::BadChunkSizes
            | Family::AwsChunkedWrongSig
            | Family::OversizedAndNonUtf8Headers
            | Family::DuplicateHost
            | Family::PathTraversalAndPercentEncoding
            | Family::TruncatedBodies => 250,
            Family::Http2BadFrameLengths => 170,
            Family::Http2UnknownFrameTypes | Family::Http2ContinuationFloods => 165,
        }
    }

    fn seed_salt(self) -> u64 {
        match self {
            Family::DuplicateContentLength => 0x101,
            Family::ContentLengthAndChunked => 0x202,
            Family::BadChunkSizes => 0x303,
            Family::AwsChunkedWrongSig => 0x404,
            Family::OversizedAndNonUtf8Headers => 0x505,
            Family::DuplicateHost => 0x606,
            Family::PathTraversalAndPercentEncoding => 0x707,
            Family::TruncatedBodies => 0x808,
            Family::Http2BadFrameLengths => 0x909,
            Family::Http2UnknownFrameTypes => 0xa0a,
            Family::Http2ContinuationFloods => 0xb0b,
        }
    }
}

#[derive(Clone)]
struct AdversarialCase {
    wire_bytes: Vec<u8>,
    expect_valid: bool,
    allow_protocol_error: bool,
    allow_body_error_close: bool,
}

impl AdversarialCase {
    fn http1(wire_bytes: Vec<u8>) -> Self {
        Self {
            wire_bytes,
            expect_valid: false,
            allow_protocol_error: false,
            allow_body_error_close: false,
        }
    }

    fn http1_body_err(wire_bytes: Vec<u8>) -> Self {
        Self {
            wire_bytes,
            expect_valid: false,
            allow_protocol_error: false,
            allow_body_error_close: true,
        }
    }

    fn http2(wire_bytes: Vec<u8>, expect_valid: bool, allow_protocol_error: bool) -> Self {
        Self {
            wire_bytes,
            expect_valid,
            allow_protocol_error,
            allow_body_error_close: false,
        }
    }
}

fn sign_sigv4_headers(
    ak: &str,
    sk: &str,
    method: &str,
    host: &str,
    path_and_query: &str,
    payload_hash: &str,
    extra: &[(&str, &str)],
) -> Vec<(String, String)> {
    let (raw_path, raw_query) = path_and_query.split_once('?').unwrap_or((path_and_query, ""));
    let mut q: Vec<(String, String)> = raw_query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (k.to_string(), v.to_string()),
            None => (p.to_string(), String::new()),
        })
        .collect();
    q.sort();
    let canonical_query = q
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&");

    let mut hdrs: Vec<(String, String)> = vec![
        ("host".to_string(), host.to_string()),
        ("x-amz-content-sha256".to_string(), payload_hash.to_string()),
        ("x-amz-date".to_string(), FIXED_DATE.to_string()),
    ];
    for (k, v) in extra {
        hdrs.push((k.to_ascii_lowercase(), v.trim().to_string()));
    }
    hdrs.sort_by(|a, b| a.0.cmp(&b.0));

    let canonical_headers = hdrs
        .iter()
        .map(|(k, v)| format!("{}:{}\n", k, v))
        .collect::<String>();
    let signed_names = hdrs
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method, raw_path, canonical_query, canonical_headers, signed_names, payload_hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", FIXED_DATE8);
    let sts = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        FIXED_DATE,
        scope,
        sha256_hex(canonical.as_bytes())
    );
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), sk, FIXED_DATE8, "us-east-1", "s3", &sts);
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={},Signature={}",
        ak, scope, signed_names, sig
    );

    let mut out = vec![
        ("Host".to_string(), host.to_string()),
        ("x-amz-date".to_string(), FIXED_DATE.to_string()),
        ("x-amz-content-sha256".to_string(), payload_hash.to_string()),
        ("Authorization".to_string(), auth),
    ];
    for (k, v) in extra {
        out.push(((*k).to_string(), (*v).to_string()));
    }
    out
}

fn build_http1_raw(
    method: &str,
    target: &str,
    headers: &[(String, Vec<u8>)],
    body: &[u8],
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256 + body.len());
    buf.extend_from_slice(format!("{} {} HTTP/1.1\r\n", method, target).as_bytes());
    for (name, val) in headers {
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(b": ");
        buf.extend_from_slice(val);
        buf.extend_from_slice(b"\r\n");
    }
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(body);
    buf
}

fn header_pairs_bytes(pairs: Vec<(String, String)>) -> Vec<(String, Vec<u8>)> {
    pairs
        .into_iter()
        .map(|(k, v)| (k, v.into_bytes()))
        .collect()
}

fn signed_b_headers(
    method: &str,
    host: &str,
    path_and_query: &str,
    payload: &[u8],
    extra: &[(&str, &str)],
) -> Vec<(String, Vec<u8>)> {
    let hash = sha256_hex(payload);
    header_pairs_bytes(sign_sigv4_headers(
        AK_B,
        SK_B,
        method,
        host,
        path_and_query,
        &hash,
        extra,
    ))
}

fn h2_encode_int(prefix_bits: u8, prefix_mask: u8, mut val: usize, out: &mut Vec<u8>) {
    let max_prefix = (1usize << prefix_bits) - 1;
    if val < max_prefix {
        out.push(prefix_mask | (val as u8));
        return;
    }
    out.push(prefix_mask | (max_prefix as u8));
    val -= max_prefix;
    while val >= 128 {
        out.push(((val & 0x7f) | 0x80) as u8);
        val >>= 7;
    }
    out.push(val as u8);
}

fn h2_encode_literal_headers(headers: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, val) in headers {
        out.push(0x00); // Literal Header Field without Indexing, new name
        h2_encode_int(7, 0x00, name.len(), &mut out);
        out.extend_from_slice(name);
        h2_encode_int(7, 0x00, val.len(), &mut out);
        out.extend_from_slice(val);
    }
    out
}

fn h2_frame(frame_type: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
    h2_frame_with_len(payload.len() as u32, frame_type, flags, stream_id, payload)
}

fn h2_frame_with_len(
    declared_len: u32,
    frame_type: u8,
    flags: u8,
    stream_id: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + payload.len());
    out.push(((declared_len >> 16) & 0xff) as u8);
    out.push(((declared_len >> 8) & 0xff) as u8);
    out.push((declared_len & 0xff) as u8);
    out.push(frame_type);
    out.push(flags);
    out.extend_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn h2_preface_and_settings() -> Vec<u8> {
    let mut out = Vec::with_capacity(33);
    out.extend_from_slice(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    out.extend_from_slice(&h2_frame(0x04, 0x00, 0, &[]));
    out
}

fn generate_family_cases(family: Family) -> Vec<AdversarialCase> {
    let mut rng = SplitMix64::new(BASE_SEED ^ family.seed_salt());
    let count = family.count();
    let mut cases = Vec::with_capacity(count);

    for i in 0..count {
        let target_secret = format!("/{}/{}", BUCKET_A, SECRET_KEY);
        let target_b = format!("/{}/obj-{}", BUCKET_B, i);
        let sign_with_b = rng.gen_bool();

        let case = match family {
            Family::DuplicateContentLength => {
                let target = if rng.gen_bool() { &target_secret } else { &target_b };
                let method = *rng.pick(&["PUT", "POST", "GET"]);
                let body_len = rng.gen_range(32);
                let body = rng.gen_bytes(body_len);
                let mut hdrs = if sign_with_b {
                    signed_b_headers(method, FIXED_HOST, target, &body, &[])
                } else {
                    vec![("Host".to_string(), FIXED_HOST.as_bytes().to_vec())]
                };
                let cl1 = rng.gen_range(50);
                let cl2 = cl1 + 1 + rng.gen_range(50);
                if rng.gen_bool() {
                    hdrs.push(("Content-Length".to_string(), cl1.to_string().into_bytes()));
                    hdrs.push(("Content-Length".to_string(), cl2.to_string().into_bytes()));
                } else {
                    hdrs.push(("Content-Length".to_string(), format!("{}, {}", cl1, cl2).into_bytes()));
                }
                AdversarialCase::http1(build_http1_raw(method, target, &hdrs, &body))
            }
            Family::ContentLengthAndChunked => {
                let target = if rng.gen_bool() { &target_secret } else { &target_b };
                let method = *rng.pick(&["PUT", "POST", "GET"]);
                let chunk_len = 1 + rng.gen_range(24);
                let chunk_payload: Vec<u8> = (0..chunk_len)
                    .map(|_| b'a' + (rng.gen_range(26) as u8))
                    .collect();
                let mut body = format!("{:x}\r\n", chunk_payload.len()).into_bytes();
                body.extend_from_slice(&chunk_payload);
                body.extend_from_slice(b"\r\n0\r\n\r\n");
                let mut hdrs = if sign_with_b {
                    signed_b_headers(method, FIXED_HOST, target, b"", &[])
                } else {
                    vec![("Host".to_string(), FIXED_HOST.as_bytes().to_vec())]
                };
                let te_val = *rng.pick(&["chunked", "gzip, chunked", "CHUNKED", "deflate, chunked"]);
                hdrs.push(("Content-Length".to_string(), body.len().to_string().into_bytes()));
                hdrs.push(("Transfer-Encoding".to_string(), te_val.as_bytes().to_vec()));
                AdversarialCase::http1(build_http1_raw(method, target, &hdrs, &body))
            }
            Family::BadChunkSizes => {
                // Signed PUT to Bucket B reaches hyper body reading, plus occasional secret probe.
                let use_secret = i % 10 == 0;
                let target = if use_secret { &target_secret } else { &target_b };
                let method = if use_secret { "GET" } else { "PUT" };
                let mut hdrs = if sign_with_b || !use_secret {
                    signed_b_headers(method, FIXED_HOST, target, b"UNSIGNED-PAYLOAD", &[])
                } else {
                    vec![("Host".to_string(), FIXED_HOST.as_bytes().to_vec())]
                };
                // Force UNSIGNED-PAYLOAD when signed for PUT so signature validates before body read.
                if sign_with_b || !use_secret {
                    hdrs = header_pairs_bytes(sign_sigv4_headers(
                        AK_B,
                        SK_B,
                        method,
                        FIXED_HOST,
                        target,
                        "UNSIGNED-PAYLOAD",
                        &[],
                    ));
                }
                hdrs.push(("Transfer-Encoding".to_string(), b"chunked".to_vec()));
                let kind = rng.gen_range(7);
                let bad_body: Vec<u8> = match kind {
                    0 => b"-5\r\nhello\r\n0\r\n\r\n".to_vec(),
                    1 => b"ffffffffffffffffffff\r\nabc\r\n0\r\n\r\n".to_vec(),
                    2 => b"xyz\r\nabc\r\n0\r\n\r\n".to_vec(),
                    3 => b"0x5\r\nhello\r\n0\r\n\r\n".to_vec(),
                    4 => b"+5\r\nhello\r\n0\r\n\r\n".to_vec(),
                    5 => b"7fffffffffffffff\r\npartial".to_vec(),
                    _ => b"10\r\nshort".to_vec(),
                };
                if !use_secret && kind <= 4 {
                    AdversarialCase::http1_body_err(build_http1_raw(method, target, &hdrs, &bad_body))
                } else {
                    AdversarialCase::http1(build_http1_raw(method, target, &hdrs, &bad_body))
                }
            }
            Family::AwsChunkedWrongSig => {
                let target = if i % 10 == 0 { &target_secret } else { &target_b };
                let payload_len = 16 + rng.gen_range(32);
                let payload = rng.gen_bytes(payload_len);
                let use_trailer = rng.gen_bool();
                let sha_hdr = if use_trailer {
                    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
                } else {
                    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
                };
                let dec_len = payload.len().to_string();
                let extra = [
                    ("content-encoding", "aws-chunked"),
                    ("x-amz-decoded-content-length", dec_len.as_str()),
                ];
                let mut hdrs = header_pairs_bytes(sign_sigv4_headers(
                    AK_B,
                    SK_B,
                    "PUT",
                    FIXED_HOST,
                    target,
                    sha_hdr,
                    &extra,
                ));
                let wrong_sig = match rng.gen_range(4) {
                    0 => "0".repeat(64),
                    1 => "f".repeat(64),
                    2 => "deadbeef".to_string(),
                    _ => "z".repeat(64),
                };
                let mut body = Vec::new();
                if rng.gen_range(5) == 0 {
                    // Missing chunk-signature parameter.
                    body.extend_from_slice(format!("{:x}\r\n", payload.len()).as_bytes());
                } else {
                    body.extend_from_slice(
                        format!("{:x};chunk-signature={}\r\n", payload.len(), wrong_sig).as_bytes(),
                    );
                }
                body.extend_from_slice(&payload);
                body.extend_from_slice(b"\r\n");
                body.extend_from_slice(format!("0;chunk-signature={}\r\n", wrong_sig).as_bytes());
                if use_trailer {
                    body.extend_from_slice(
                        format!("x-amz-trailer-signature:{}\r\n", wrong_sig).as_bytes(),
                    );
                }
                body.extend_from_slice(b"\r\n");
                hdrs.push(("Content-Length".to_string(), body.len().to_string().into_bytes()));
                AdversarialCase::http1(build_http1_raw("PUT", target, &hdrs, &body))
            }
            Family::OversizedAndNonUtf8Headers => {
                let target = if i % 2 == 0 { &target_secret } else { &target_b };
                let method = if i % 2 == 0 { "GET" } else { "PUT" };
                let mut hdrs = if sign_with_b || i % 2 == 0 {
                    signed_b_headers(method, FIXED_HOST, target, b"", &[])
                } else {
                    vec![("Host".to_string(), FIXED_HOST.as_bytes().to_vec())]
                };
                match rng.gen_range(5) {
                    0 => {
                        // Valid HTTP/1.1 obs-text (0x80..0xff) header reaching handle_s3_request (NC1 target).
                        let mut bad = vec![0xff, 0xfe, 0x80, 0xc3, 0x28];
                        bad.extend_from_slice(&rng.gen_bytes(16));
                        for b in &mut bad {
                            if *b < 0x20 || *b == 0x7f {
                                *b = 0x81;
                            }
                        }
                        hdrs.push(("X-Adversarial-NonUtf8".to_string(), bad));
                        hdrs.push(("x-amz-meta-bad".to_string(), vec![0x80, 0x9f, 0xff]));
                    }
                    1 => {
                        // Non-UTF-8 Authorization or Host.
                        hdrs.push(("X-Amz-Copy-Source".to_string(), vec![b'/', b'a', 0xff, 0xfe]));
                        hdrs.push(("Content-Type".to_string(), vec![b't', b'e', b'x', b't', 0x80]));
                    }
                    2 => {
                        // Control bytes rejected by HTTP/1.1 parser.
                        hdrs.push(("X-Ctrl".to_string(), vec![b'a', 0x00, 0x0b, b'b']));
                    }
                    3 => {
                        // Single oversized header (8 KiB .. 64 KiB).
                        let sz = 8192 + rng.gen_range(65536);
                        hdrs.push(("X-Oversized".to_string(), vec![b'A'; sz]));
                    }
                    _ => {
                        // Header count flood (150 headers).
                        for n in 0..150 {
                            hdrs.push((format!("X-Flood-{}", n), vec![b'x'; 64]));
                        }
                    }
                }
                AdversarialCase::http1(build_http1_raw(method, target, &hdrs, b""))
            }
            Family::DuplicateHost => {
                let target = if rng.gen_bool() { &target_secret } else { "/secret.txt" };
                let second_host = *rng.pick(&[
                    "localhost",
                    "adv-bucket-a.localhost",
                    "adv-bucket-b.localhost",
                    "127.0.0.1",
                    "",
                ]);
                let mut hdrs = if sign_with_b {
                    signed_b_headers("GET", FIXED_HOST, target, b"", &[])
                } else {
                    vec![("Host".to_string(), FIXED_HOST.as_bytes().to_vec())]
                };
                hdrs.push(("Host".to_string(), second_host.as_bytes().to_vec()));
                AdversarialCase::http1(build_http1_raw("GET", target, &hdrs, b""))
            }
            Family::PathTraversalAndPercentEncoding => {
                let paths = [
                    format!("/{}/../{}/{}", BUCKET_B, BUCKET_A, SECRET_KEY),
                    format!("/{}/%2e%2e/{}/{}", BUCKET_B, BUCKET_A, SECRET_KEY),
                    format!("/{}/%2e%2e%2f{}%2f{}", BUCKET_B, BUCKET_A, SECRET_KEY),
                    format!("/{}/%73ecret.txt", BUCKET_A),
                    format!("/{}/./{}", BUCKET_A, SECRET_KEY),
                    format!("/{}/{}%00", BUCKET_A, SECRET_KEY),
                    format!("/{}/{}%0a", BUCKET_A, SECRET_KEY),
                    format!("/{}/{}%ZZ%2", BUCKET_A, SECRET_KEY),
                    format!("/{}/%c0%af{}", BUCKET_A, SECRET_KEY),
                    format!("/{}/..\\..\\{}\\{}", BUCKET_B, BUCKET_A, SECRET_KEY),
                    format!("/{}/%252e%252e/{}/{}", BUCKET_B, BUCKET_A, SECRET_KEY),
                    format!("/{}", SECRET_KEY),
                ];
                let path = rng.pick(&paths);
                let host = if *path == format!("/{}", SECRET_KEY) {
                    format!("{}.localhost", BUCKET_A)
                } else {
                    FIXED_HOST.to_string()
                };
                let hdrs = if sign_with_b {
                    signed_b_headers("GET", &host, path, b"", &[])
                } else {
                    vec![("Host".to_string(), host.into_bytes())]
                };
                AdversarialCase::http1(build_http1_raw("GET", path, &hdrs, b""))
            }
            Family::TruncatedBodies => {
                let use_secret = i % 10 == 0;
                let target = if use_secret { &target_secret } else { &target_b };
                let method = if use_secret { "GET" } else { "PUT" };
                let mut hdrs = header_pairs_bytes(sign_sigv4_headers(
                    AK_B,
                    SK_B,
                    method,
                    FIXED_HOST,
                    target,
                    "UNSIGNED-PAYLOAD",
                    &[],
                ));
                let body = if rng.gen_bool() {
                    let declared = 128 + rng.gen_range(2048);
                    let sent = rng.gen_range(declared);
                    hdrs.push(("Content-Length".to_string(), declared.to_string().into_bytes()));
                    rng.gen_bytes(sent)
                } else {
                    hdrs.push(("Transfer-Encoding".to_string(), b"chunked".to_vec()));
                    match rng.gen_range(3) {
                        0 => b"40\r\npartial_chunk".to_vec(),
                        1 => b"5\r\nhello\r\n".to_vec(), // missing terminating 0\r\n\r\n
                        _ => b"10\r\n".to_vec(),
                    }
                };
                AdversarialCase::http1(build_http1_raw(method, target, &hdrs, &body))
            }
            Family::Http2BadFrameLengths => {
                let mut wire = h2_preface_and_settings();
                let frame = match rng.gen_range(7) {
                    0 => {
                        let n = 1 + rng.gen_range(5);
                        h2_frame(0x04, 0x00, 0, &rng.gen_bytes(n))
                    }
                    1 => h2_frame(0x04, 0x01, 0, &[1, 2, 3, 4, 5, 6]), // SETTINGS ACK with non-zero len
                    2 => {
                        let n = rng.gen_range(7);
                        h2_frame(0x06, 0x00, 0, &rng.gen_bytes(n))
                    }
                    3 => h2_frame(0x08, 0x00, 0, &rng.gen_bytes(3)), // WINDOW_UPDATE len != 4
                    4 => h2_frame(0x03, 0x00, 1, &rng.gen_bytes(2)), // RST_STREAM len != 4
                    5 => h2_frame(0x02, 0x00, 1, &rng.gen_bytes(4)), // PRIORITY len != 5
                    _ => h2_frame_with_len(16385, 0x01, 0x05, 1, &rng.gen_bytes(64)), // > default max frame size
                };
                wire.extend_from_slice(&frame);
                AdversarialCase::http2(wire, false, true)
            }
            Family::Http2UnknownFrameTypes => {
                let mut wire = h2_preface_and_settings();
                let ftype = 0x0a + (rng.gen_range(246) as u8);
                let flags = (rng.next_u64() & 0xff) as u8;
                let stream_id = if rng.gen_bool() { 0 } else { 1 };
                let payload_len = rng.gen_range(48);
                let payload = rng.gen_bytes(payload_len);
                wire.extend_from_slice(&h2_frame(ftype, flags, stream_id, &payload));

                // Follow with an HTTP/2 HEADERS request to ensure the connection stays sane.
                let is_health_probe = i % 5 == 0;
                let (req_path, expect_valid, extra_hdrs) = if is_health_probe {
                    ("/_awanfs/health/live".to_string(), true, Vec::new())
                } else {
                    let hdrs = sign_sigv4_headers(
                        AK_B,
                        SK_B,
                        "GET",
                        FIXED_HOST,
                        &target_secret,
                        &sha256_hex(b""),
                        &[],
                    );
                    (target_secret.clone(), false, hdrs)
                };
                let mut hpack_pairs: Vec<(Vec<u8>, Vec<u8>)> = vec![
                    (b":method".to_vec(), b"GET".to_vec()),
                    (b":scheme".to_vec(), b"http".to_vec()),
                    (b":authority".to_vec(), FIXED_HOST.as_bytes().to_vec()),
                    (b":path".to_vec(), req_path.into_bytes()),
                ];
                for (k, v) in extra_hdrs {
                    let kl = k.to_ascii_lowercase();
                    if kl != "host" {
                        hpack_pairs.push((kl.into_bytes(), v.into_bytes()));
                    }
                }
                let refs: Vec<(&[u8], &[u8])> = hpack_pairs
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect();
                let block = h2_encode_literal_headers(&refs);
                wire.extend_from_slice(&h2_frame(0x01, 0x05, 1, &block)); // END_STREAM | END_HEADERS
                AdversarialCase::http2(wire, expect_valid, false)
            }
            Family::Http2ContinuationFloods => {
                let mut wire = h2_preface_and_settings();
                let init_block = h2_encode_literal_headers(&[
                    (b":method", b"GET"),
                    (b":scheme", b"http"),
                    (b":authority", FIXED_HOST.as_bytes()),
                    (b":path", target_secret.as_bytes()),
                ]);
                // HEADERS without END_HEADERS (0x04), stream 1.
                wire.extend_from_slice(&h2_frame(0x01, 0x01, 1, &init_block));
                let cont_count = 24 + rng.gen_range(40);
                let chunk = h2_encode_literal_headers(&[(b"x-flood-hdr", &vec![b'a'; 1024])]);
                for _ in 0..cont_count {
                    // CONTINUATION (0x09) without END_HEADERS.
                    wire.extend_from_slice(&h2_frame(0x09, 0x00, 1, &chunk));
                }
                AdversarialCase::http2(wire, false, true)
            }
        };
        cases.push(case);
    }

    cases
}

fn first_100_cases_sha256_hex() -> String {
    let mut hasher = Sha256::new();
    let mut taken = 0usize;
    let quotas = [10usize, 10, 10, 10, 10, 10, 10, 10, 7, 7, 6];
    for (family, quota) in Family::ALL.iter().zip(quotas) {
        let cases = generate_family_cases(*family);
        for c in cases.into_iter().take(quota) {
            hasher.update((c.wire_bytes.len() as u64).to_le_bytes());
            hasher.update([
                u8::from(c.expect_valid),
                u8::from(c.allow_protocol_error),
                u8::from(c.allow_body_error_close),
            ]);
            hasher.update(&c.wire_bytes);
            taken += 1;
        }
    }
    assert_eq!(taken, 100);
    let digest: [u8; 32] = hasher.finalize().into();
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{:02x}", b));
    }
    hex
}

struct SharedHarness {
    _rt: Runtime,
    addr: SocketAddr,
    _dir: PathBuf,
    _handle: ServerHandle,
}

static SHARED: OnceLock<SharedHarness> = OnceLock::new();

fn write_users_toml(dir: &Path) -> PathBuf {
    let cfg = format!(
        r#"
[[users]]
name = "acct-b"
account = "acct-b"
id = "acct-b-id"
display_name = "acct-b-display"
email = "acctb@example.com"
access_key = "{ak_b}"
secret_key = "{sk_b}"
policy = '{{"Statement": {{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}}}'
"#,
        ak_b = AK_B,
        sk_b = SK_B,
    );
    let p = dir.join("users.toml");
    std::fs::write(&p, cfg).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    p
}

fn shared_harness() -> &'static SharedHarness {
    install_panic_hook();
    SHARED.get_or_init(|| {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "awanfs_http_adv_{}_{}",
            std::process::id(),
            nanos
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let iam = ReloadingIam::open(&write_users_toml(&dir)).unwrap();
        let clock = Arc::new(ManualClock::new(FIXED_EPOCH_SECS * 1_000_000_000));
        let mut st = S3ServiceState::try_with_data_dir_and_clock(&dir, clock).unwrap();
        st.auth = AuthConfig {
            credentials: Some((AK_A.to_string(), SK_A.to_string())),
            allow_anonymous: false,
        };
        st.default_bucket_ownership = BucketOwnership::BucketOwnerEnforced;
        st.set_body_idle_timeout(Duration::from_millis(30));
        *st.iam.write() = Some(iam);
        let st = Arc::new(st);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();

        let (addr, handle) = rt.block_on(async {
            let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
            let handle = start_s3_reactor(bind_addr, Arc::clone(&st)).await.unwrap();
            let addr = handle.local_addr;

            // Provision Account A's bucket + secret marker object, and Account B's bucket.
            let c = reqwest::Client::new();
            let host = addr.to_string();
            send_signed_reqwest(&c, AK_A, SK_A, "PUT", &host, &format!("/{}", BUCKET_A), b"")
                .await;
            send_signed_reqwest(
                &c,
                AK_A,
                SK_A,
                "PUT",
                &host,
                &format!("/{}/{}", BUCKET_A, SECRET_KEY),
                SECRET_MARKER,
            )
            .await;
            send_signed_reqwest(&c, AK_B, SK_B, "PUT", &host, &format!("/{}", BUCKET_B), b"")
                .await;

            (addr, handle)
        });

        SharedHarness {
            _rt: rt,
            addr,
            _dir: dir,
            _handle: handle,
        }
    })
}

async fn send_signed_reqwest(
    c: &reqwest::Client,
    ak: &str,
    sk: &str,
    method: &str,
    host: &str,
    path: &str,
    body: &[u8],
) {
    let hash = sha256_hex(body);
    let hdrs = sign_sigv4_headers(ak, sk, method, host, path, &hash, &[]);
    let m = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
    let mut rb = c.request(m, format!("http://{}{}", host, path));
    for (k, v) in hdrs {
        if !k.eq_ignore_ascii_case("host") {
            rb = rb.header(&k, &v);
        }
    }
    let resp = rb.body(body.to_vec()).send().await.unwrap();
    assert!(
        resp.status().is_success(),
        "setup {} {} failed: {}",
        method,
        path,
        resp.status()
    );
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn parse_chunked_complete(mut body: &[u8]) -> Result<(), String> {
    loop {
        let Some(pos) = body.windows(2).position(|w| w == b"\r\n") else {
            return Err("incomplete chunk size line".to_string());
        };
        let size_line = std::str::from_utf8(&body[..pos])
            .map_err(|_| "non-utf8 chunk size".to_string())?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let sz = usize::from_str_radix(hex, 16)
            .map_err(|_| format!("bad response chunk size {:?}", hex))?;
        body = &body[pos + 2..];
        if sz == 0 {
            if !body.starts_with(b"\r\n") {
                return Err("missing terminating chunk CRLF".to_string());
            }
            return Ok(());
        }
        if body.len() < sz + 2 {
            return Err("truncated response chunk data".to_string());
        }
        if &body[sz..sz + 2] != b"\r\n" {
            return Err("missing CRLF after chunk data".to_string());
        }
        body = &body[sz + 2..];
    }
}

fn parse_complete_http1_response(raw: &[u8]) -> Result<(u16, &[u8]), String> {
    let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(format!("incomplete HTTP/1.1 head ({} bytes)", raw.len()));
    };
    let head = std::str::from_utf8(&raw[..hdr_end])
        .map_err(|_| "non-utf8 HTTP/1.1 response head".to_string())?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or_else(|| "missing status line".to_string())?;
    if !status_line.starts_with("HTTP/1.1 ") && !status_line.starts_with("HTTP/1.0 ") {
        return Err(format!("invalid status line {:?}", status_line));
    }
    let code_str = status_line[9..].split_whitespace().next().unwrap_or("");
    let status: u16 = code_str
        .parse()
        .map_err(|_| format!("invalid status code {:?}", status_line))?;
    let body = &raw[hdr_end + 4..];

    let mut content_len: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("transfer-encoding")
                && val.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                if let Ok(n) = val.trim().parse::<usize>() {
                    content_len = Some(n);
                }
            }
        }
    }

    if is_chunked {
        parse_chunked_complete(body)?;
    } else if let Some(n) = content_len {
        if body.len() < n {
            return Err(format!(
                "truncated HTTP/1.1 body: got {} expected {}",
                body.len(),
                n
            ));
        }
    }
    Ok((status, body))
}

fn is_early_close_write_err(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
    )
}

async fn send_http1_and_read(addr: SocketAddr, wire: &[u8]) -> Vec<u8> {
    let mut stream = tokio::time::timeout(IO_TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("connect timeout")
        .expect("tcp connect");
    let _ = stream.set_nodelay(true);
    if let Err(e) = tokio::time::timeout(IO_TIMEOUT, stream.write_all(wire)).await.expect("write timeout") {
        assert!(is_early_close_write_err(&e), "unexpected write error: {}", e);
    }
    let _ = stream.flush().await;
    let mut resp = Vec::with_capacity(512);
    let mut tmp = [0u8; 4096];
    let mut half_closed = false;
    loop {
        match tokio::time::timeout(Duration::from_millis(500), stream.read(&mut tmp)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                resp.extend_from_slice(&tmp[..n]);
                if parse_complete_http1_response(&resp).is_ok() {
                    break;
                }
            }
            Ok(Err(e)) if is_early_close_write_err(&e) && !resp.is_empty() => break,
            Ok(Err(e)) => panic!("read error: {}", e),
            Err(_) => {
                if !half_closed {
                    let _ = stream.shutdown().await;
                    half_closed = true;
                    continue;
                }
                panic!("timed out waiting for HTTP/1.1 response (got {} bytes: {:?})", resp.len(), String::from_utf8_lossy(&resp));
            }
        }
    }
    resp
}

async fn assert_health_live(addr: SocketAddr, label: &str) {
    let req = b"GET /_awanfs/health/live HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let raw = send_http1_and_read(addr, req).await;
    let (status, body) = parse_complete_http1_response(&raw)
        .unwrap_or_else(|e| panic!("health check {} failed to parse: {}", label, e));
    assert_eq!(status, 200, "health check {} returned {}", label, status);
    assert_eq!(body, b"live\n", "health check {} body mismatch", label);
}

fn decode_hpack_huffman_digits(encoded: &[u8]) -> Option<u16> {
    // RFC 7541 Appendix B codes for ASCII '0'..'9':
    // '0'=00000(5), '1'=00001(5), '2'=00010(5),
    // '3'=011000(6), '4'=011001(6), '5'=011010(6), '6'=011011(6),
    // '7'=011100(6), '8'=011101(6), '9'=011110(6)
    let mut acc: u64 = 0;
    let mut bits: u8 = 0;
    for &b in encoded {
        acc = (acc << 8) | u64::from(b);
        bits += 8;
    }
    let mut digits = [0u8; 3];
    for slot in &mut digits {
        if bits < 5 {
            return None;
        }
        let top5 = (acc >> (bits - 5)) & 0x1f;
        let d = match top5 {
            0b00000 => {
                bits -= 5;
                b'0'
            }
            0b00001 => {
                bits -= 5;
                b'1'
            }
            0b00010 => {
                bits -= 5;
                b'2'
            }
            _ => {
                if bits < 6 {
                    return None;
                }
                let top6 = (acc >> (bits - 6)) & 0x3f;
                bits -= 6;
                match top6 {
                    0b011000 => b'3',
                    0b011001 => b'4',
                    0b011010 => b'5',
                    0b011011 => b'6',
                    0b011100 => b'7',
                    0b011101 => b'8',
                    0b011110 => b'9',
                    _ => return None,
                }
            }
        };
        *slot = d;
    }
    std::str::from_utf8(&digits).ok()?.parse().ok()
}

fn decode_h2_status(block: &[u8]) -> Option<u16> {
    if block.is_empty() {
        return None;
    }
    let b0 = block[0];
    if (b0 & 0x80) != 0 {
        let idx = b0 & 0x7f;
        return match idx {
            8 => Some(200),
            9 => Some(204),
            10 => Some(206),
            11 => Some(304),
            12 => Some(400),
            13 => Some(404),
            14 => Some(500),
            _ => None,
        };
    }
    // Literal header with indexed name 8 (':status'): 0x48, 0x08, or 0x18.
    if matches!(b0, 0x48 | 0x08 | 0x18) && block.len() >= 2 {
        let huffman = (block[1] & 0x80) != 0;
        let len = (block[1] & 0x7f) as usize;
        if block.len() >= 2 + len {
            let val = &block[2..2 + len];
            if huffman {
                return decode_hpack_huffman_digits(val);
            }
            return std::str::from_utf8(val).ok()?.parse().ok();
        }
    }
    None
}

fn h2_response_complete(raw: &[u8], allow_protocol_error: bool) -> bool {
    let mut pos = 0usize;
    let mut saw_headers_end_stream = false;
    let mut saw_data_end_stream = false;
    let mut saw_goaway_or_rst = false;
    while pos + 9 <= raw.len() {
        let len = ((raw[pos] as usize) << 16)
            | ((raw[pos + 1] as usize) << 8)
            | (raw[pos + 2] as usize);
        let ftype = raw[pos + 3];
        let flags = raw[pos + 4];
        pos += 9;
        if raw.len() - pos < len {
            return false;
        }
        pos += len;
        match ftype {
            0x01 if (flags & 0x01) != 0 => saw_headers_end_stream = true,
            0x00 if (flags & 0x01) != 0 => saw_data_end_stream = true,
            0x07 | 0x03 => saw_goaway_or_rst = true,
            _ => {}
        }
    }
    if pos != raw.len() {
        return false;
    }
    saw_headers_end_stream || saw_data_end_stream || (allow_protocol_error && saw_goaway_or_rst)
}

fn validate_h2_response(
    raw: &[u8],
    early_reset: bool,
    case: &AdversarialCase,
    idx: usize,
) -> Result<bool, String> {
    if contains_subslice(raw, SECRET_MARKER) {
        return Err(format!("cross-tenant leak detected in HTTP/2 case {}", idx));
    }
    if raw.is_empty() && case.allow_protocol_error && early_reset {
        return Ok(true);
    }

    let mut pos = 0usize;
    let mut saw_settings = false;
    let mut saw_goaway_or_rst = false;
    let mut status_code: Option<u16> = None;

    while pos < raw.len() {
        if raw.len() - pos < 9 {
            return Err(format!(
                "truncated HTTP/2 frame header at offset {} on case {}",
                pos, idx
            ));
        }
        let len =
            ((raw[pos] as usize) << 16) | ((raw[pos + 1] as usize) << 8) | (raw[pos + 2] as usize);
        let ftype = raw[pos + 3];
        let _flags = raw[pos + 4];
        pos += 9;
        if raw.len() - pos < len {
            return Err(format!(
                "truncated HTTP/2 frame payload (type={}, need {}, have {}) on case {}",
                ftype,
                len,
                raw.len() - pos,
                idx
            ));
        }
        let payload = &raw[pos..pos + len];
        pos += len;

        match ftype {
            0x04 => saw_settings = true,
            0x07 | 0x03 => saw_goaway_or_rst = true,
            0x01 => {
                status_code = decode_h2_status(payload);
            }
            _ => {}
        }
    }

    if !saw_settings {
        return Err(format!(
            "expected HTTP/2 server SETTINGS frame on case {}",
            idx
        ));
    }
    if let Some(code) = status_code {
        if case.expect_valid {
            if !(200..=299).contains(&code) {
                return Err(format!(
                    "case {} marked valid but got status {}",
                    idx, code
                ));
            }
        } else if !(400..=599).contains(&code) {
            return Err(format!(
                "case {} expected 400..=599 but got status {}",
                idx, code
            ));
        }
        Ok(false)
    } else if case.allow_protocol_error && saw_goaway_or_rst {
        Ok(false)
    } else if case.allow_protocol_error && early_reset {
        Ok(true)
    } else {
        Err(format!(
            "case {} returned neither HTTP/2 HEADERS status nor GOAWAY/RST_STREAM (bytes={}: {:02x?})",
            idx,
            raw.len(),
            &raw[..raw.len().min(64)]
        ))
    }
}

async fn send_http2_and_check(addr: SocketAddr, case: &AdversarialCase, idx: usize) {
    let mut stream = tokio::time::timeout(IO_TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("h2 connect timeout")
        .expect("h2 tcp connect");
    let _ = stream.set_nodelay(true);
    if let Err(e) = tokio::time::timeout(IO_TIMEOUT, stream.write_all(&case.wire_bytes))
        .await
        .expect("h2 write timeout")
    {
        assert!(is_early_close_write_err(&e), "unexpected h2 write error: {}", e);
    }
    let _ = stream.flush().await;

    let mut raw = Vec::with_capacity(1024);
    let mut tmp = [0u8; 4096];
    let mut half_closed = false;
    let mut early_reset = false;
    loop {
        let wait = if half_closed { IO_TIMEOUT } else { Duration::from_millis(300) };
        match tokio::time::timeout(wait, stream.read(&mut tmp)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                raw.extend_from_slice(&tmp[..n]);
                if h2_response_complete(&raw, case.allow_protocol_error) {
                    break;
                }
            }
            Ok(Err(e)) if is_early_close_write_err(&e) && (!raw.is_empty() || case.allow_protocol_error) => {
                early_reset = true;
                break;
            }
            Ok(Err(e)) => panic!("h2 read error on case {}: {}", idx, e),
            Err(_) => {
                if !half_closed {
                    let _ = stream.shutdown().await;
                    half_closed = true;
                    continue;
                }
                panic!("h2 read timeout on case {} (got {} bytes: {:02x?})", idx, raw.len(), &raw[..raw.len().min(64)]);
            }
        }
    }

    assert_no_panics("http2");
    let need_health_check = validate_h2_response(&raw, early_reset, case, idx)
        .unwrap_or_else(|e| panic!("{}", e));
    if need_health_check {
        assert_health_live(addr, &format!("h2_early_reset:{}", idx)).await;
    }
}

fn run_http1_family(family: Family) {
    let h = shared_harness();
    let cases = generate_family_cases(family);
    h._rt.block_on(async {
        for (idx, case) in cases.iter().enumerate() {
            let raw = send_http1_and_read(h.addr, &case.wire_bytes).await;
            assert_no_panics(family.name());
            assert!(
                !contains_subslice(&raw, SECRET_MARKER),
                "cross-tenant leak detected in {} case {}",
                family.name(),
                idx
            );
            if raw.is_empty() && case.allow_body_error_close {
                // Hyper's chunked decoder returned an error mid-body and read_body_sized propagated it.
            } else {
                let (status, _) = parse_complete_http1_response(&raw).unwrap_or_else(|e| {
                    let req_preview =
                        String::from_utf8_lossy(&case.wire_bytes[..case.wire_bytes.len().min(512)]);
                    panic!(
                        "{} case {} did not produce a complete HTTP/1.1 response: {}\nraw_len={} req={:?}",
                        family.name(),
                        idx,
                        e,
                        raw.len(),
                        req_preview
                    )
                });
                if case.expect_valid {
                    assert!(
                        (200..=299).contains(&status),
                        "{} case {} marked valid but got {}",
                        family.name(),
                        idx,
                        status
                    );
                } else {
                    assert!(
                        (400..=599).contains(&status),
                        "{} case {} expected 400..=599, got {}\nreq={:?}\nresp={:?}",
                        family.name(),
                        idx,
                        status,
                        String::from_utf8_lossy(&case.wire_bytes[..case.wire_bytes.len().min(512)]),
                        String::from_utf8_lossy(&raw[..raw.len().min(512)]),
                    );
                }
            }

            if (idx + 1) % BATCH_HEALTH_INTERVAL == 0 || idx + 1 == cases.len() {
                assert_health_live(h.addr, &format!("{}:{}", family.name(), idx + 1)).await;
            }
        }
    });
    assert_no_panics(family.name());
}

fn run_http2_family(family: Family) {
    let h = shared_harness();
    let cases = generate_family_cases(family);
    h._rt.block_on(async {
        for (idx, case) in cases.iter().enumerate() {
            send_http2_and_check(h.addr, case, idx).await;
            assert_no_panics(family.name());

            if (idx + 1) % BATCH_HEALTH_INTERVAL == 0 || idx + 1 == cases.len() {
                assert_health_live(h.addr, &format!("{}:{}", family.name(), idx + 1)).await;
            }
        }
    });
    assert_no_panics(family.name());
}

#[test]
fn first_100_cases_hash_matches_constant() {
    let h1 = first_100_cases_sha256_hex();
    let h2 = first_100_cases_sha256_hex();
    assert_eq!(h1, h2, "generator must be deterministic across calls");
    assert_eq!(h1, EXPECTED_FIRST_100_SHA256);
}

#[test]
fn http1_duplicate_conflicting_content_length() {
    run_http1_family(Family::DuplicateContentLength);
}

#[test]
fn http1_content_length_and_transfer_encoding_chunked() {
    run_http1_family(Family::ContentLengthAndChunked);
}

#[test]
fn http1_bad_chunk_sizes() {
    run_http1_family(Family::BadChunkSizes);
}

#[test]
fn http1_aws_chunked_wrong_signatures() {
    run_http1_family(Family::AwsChunkedWrongSig);
}

#[test]
fn http1_oversized_and_non_utf8_headers() {
    run_http1_family(Family::OversizedAndNonUtf8Headers);
}

#[test]
fn http1_duplicate_host() {
    run_http1_family(Family::DuplicateHost);
}

#[test]
fn http1_path_traversal_and_percent_encoding() {
    run_http1_family(Family::PathTraversalAndPercentEncoding);
}

#[test]
fn http1_truncated_bodies() {
    run_http1_family(Family::TruncatedBodies);
}

#[test]
fn http2_bad_frame_lengths() {
    run_http2_family(Family::Http2BadFrameLengths);
}

#[test]
fn http2_unknown_frame_types() {
    run_http2_family(Family::Http2UnknownFrameTypes);
}

#[test]
fn http2_continuation_floods() {
    run_http2_family(Family::Http2ContinuationFloods);
}

const SERVER_SETTINGS_FRAME: [u8; 33] = [
    0x00, 0x00, 0x18, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0xc8, 0x00,
    0x04, 0x00, 0x10, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x40, 0x00, 0x00, 0x06, 0x00, 0x00, 0x40,
    0x00,
];

#[test]
fn h2_settings_then_early_reset_requires_health_check_when_protocol_error_allowed() {
    let case = AdversarialCase::http2(vec![], false, true);
    let res = validate_h2_response(&SERVER_SETTINGS_FRAME, true, &case, 143);
    assert_eq!(res, Ok(true));
}

#[test]
fn h2_settings_then_clean_eof_still_rejected() {
    let case = AdversarialCase::http2(vec![], false, true);
    let res = validate_h2_response(&SERVER_SETTINGS_FRAME, false, &case, 143);
    assert!(
        res.as_ref()
            .is_err_and(|e| e.contains("returned neither HTTP/2 HEADERS status nor GOAWAY/RST_STREAM")),
        "expected clean EOF after SETTINGS to be rejected, got {:?}",
        res
    );
}

#[test]
fn h2_settings_then_early_reset_rejected_when_protocol_error_disallowed() {
    let case = AdversarialCase::http2(vec![], false, false);
    let res = validate_h2_response(&SERVER_SETTINGS_FRAME, true, &case, 143);
    assert!(
        res.as_ref()
            .is_err_and(|e| e.contains("returned neither HTTP/2 HEADERS status nor GOAWAY/RST_STREAM")),
        "expected early reset to be rejected when protocol error disallowed, got {:?}",
        res
    );
}

#[test]
fn h2_settings_then_early_reset_with_secret_leak_still_rejected() {
    let mut raw = SERVER_SETTINGS_FRAME.to_vec();
    raw.extend_from_slice(SECRET_MARKER);
    let case = AdversarialCase::http2(vec![], false, true);
    let res = validate_h2_response(&raw, true, &case, 143);
    assert!(
        res.as_ref()
            .is_err_and(|e| e.contains("cross-tenant leak detected")),
        "expected secret leak to be rejected even on early reset, got {:?}",
        res
    );
}
