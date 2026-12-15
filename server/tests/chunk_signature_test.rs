//! Owner decision 14: every chunk signature of a signed aws-chunked body is checked, chained
//! from the seed signature. And every aws-chunked form is decoded, not only the signed one.

use aws_credential_types::Credentials;
use aws_sigv4::http_request::{
    sign, PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest,
    SignatureLocation, SigningSettings, UriPathNormalizationMode,
};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::StatusCode;
use s3_server::request_log::clf_time;
use s3_server::{
    authenticate, compute_sigv4_signature, decode_aws_chunked_with_check, sha256_hex,
    start_s3_reactor, AuthConfig, ChunkCheck, ChunkedDecoder, ChunkVerifier, S3ServiceState,
    SigV4KeyCache, STREAM_PUT_MIN,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DOC_AK: &str = "AKIAIOSFODNN7EXAMPLE";
const DOC_SK: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

/// The AWS documentation example "Transferring payload in multiple chunks": 66560 bytes of
/// 'a' in chunks of 65536 and 1024, then the final chunk. Values recomputed with Python's hmac.
#[test]
fn aws_documented_chunk_signatures_are_accepted_in_order_only() {
    let mut h = HeaderMap::new();
    h.insert("x-amz-content-sha256", HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"));
    h.insert("x-amz-date", HeaderValue::from_static("20130524T000000Z"));
    h.insert("authorization", HeaderValue::from_static("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=content-encoding;content-length;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-storage-class,Signature=4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"));
    let cfg = AuthConfig { credentials: Some((DOC_AK.into(), DOC_SK.into())), allow_anonymous: false };
    let cache = SigV4KeyCache::new();
    let c1 = vec![b'a'; 65536];
    let c2 = vec![b'a'; 1024];
    let s1 = "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648";
    let s2 = "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497";
    let s3 = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9";

    let mut v = ChunkVerifier::for_request(&cfg, &h).expect("a signed streaming request");
    assert!(v.check(&cache, &c1, Some(s1)));
    assert!(v.check(&cache, &c2, Some(s2)));
    assert!(v.check(&cache, &[], Some(s3)));

    let mut v = ChunkVerifier::for_request(&cfg, &h).unwrap();
    assert!(!v.check(&cache, &c2, Some(s2)), "the second chunk's signature does not fit first");
    let mut v = ChunkVerifier::for_request(&cfg, &h).unwrap();
    let mut bad = c1.clone();
    bad[100] = b'b';
    assert!(!v.check(&cache, &bad, Some(s1)), "one changed byte");
    let mut v = ChunkVerifier::for_request(&cfg, &h).unwrap();
    assert!(!v.check(&cache, &c1, None), "a missing chunk signature");
}

const AK: &str = "AKCHUNKTEST";
const SK: &str = "chunk-secret";

fn amz_date(secs: u64) -> String {
    let t = clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20])
}

/// A signed aws-chunked PUT of `chunks`; `tamper` changes one byte of chunk 0 after signing.
fn chunked_put(c: &reqwest::Client, host: &str, path: &str, chunks: &[Vec<u8>], tamper: bool) -> reqwest::RequestBuilder {
    let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let decoded: usize = chunks.iter().map(|c| c.len()).sum();
    let canonical = format!(
        "PUT\n{}\n\nhost:{}\nx-amz-content-sha256:STREAMING-AWS4-HMAC-SHA256-PAYLOAD\nx-amz-date:{}\nx-amz-decoded-content-length:{}\n\nhost;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        path, host, date, decoded
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let cache = SigV4KeyCache::new();
    let sign = |sts: &str| compute_sigv4_signature(&cache, SK, &date[..8], "us-east-1", "s3", sts);
    let seed = sign(&format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", date, scope, sha256_hex(canonical.as_bytes())));
    let mut prev = seed.clone();
    let mut body = Vec::new();
    let empty = sha256_hex(b"");
    for (i, chunk) in chunks.iter().chain(std::iter::once(&Vec::new())).enumerate() {
        let sig = sign(&format!("AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}", date, scope, prev, empty, sha256_hex(chunk)));
        body.extend_from_slice(format!("{:x};chunk-signature={}\r\n", chunk.len(), sig).as_bytes());
        let mut data = chunk.clone();
        if tamper && i == 0 {
            data[0] ^= 1;
        }
        body.extend_from_slice(&data);
        body.extend_from_slice(b"\r\n");
        prev = sig;
    }
    c.put(format!("http://{}{}", host, path))
        .header("x-amz-date", date)
        .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
        .header("x-amz-decoded-content-length", decoded.to_string())
        .header("content-encoding", "aws-chunked")
        .header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length,Signature={}", AK, scope, seed))
        .body(body)
}

#[tokio::test]
async fn a_tampered_chunk_is_refused_and_nothing_is_stored() {
    let mut st = S3ServiceState::new();
    // Anonymous reads let the test check what was stored without signing the GET.
    st.auth = AuthConfig { credentials: Some((AK.into(), SK.into())), allow_anonymous: true };
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, state).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("http://{}/cs-bkt", host)).send().await.unwrap().status(), StatusCode::OK);
    let chunks = vec![vec![b'x'; 8192], vec![b'y'; 100]];

    let res = chunked_put(&c, &host, "/cs-bkt/good", &chunks, false).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await.unwrap());
    let got = c.get(format!("http://{}/cs-bkt/good", host)).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(got.len(), 8292);
    assert!(got[..8192].iter().all(|&b| b == b'x') && got[8192..].iter().all(|&b| b == b'y'));

    let res = chunked_put(&c, &host, "/cs-bkt/bad", &chunks, true).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert!(res.text().await.unwrap().contains("SignatureDoesNotMatch"));
    assert_eq!(c.get(format!("http://{}/cs-bkt/bad", host)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn an_unsigned_trailer_body_is_decoded_not_stored_with_its_framing() {
    let state = Arc::new(S3ServiceState::new());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, state).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/tr-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    let mut crc = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Crc32);
    crc.update(b"hello world");
    let body = format!("5\r\nhello\r\n6\r\n world\r\n0\r\nx-amz-checksum-crc32:{}\r\n\r\n", crc.finish_base64());
    let res = c
        .put(format!("{}/tr-bkt/k", url))
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", "11")
        .header("x-amz-trailer", "x-amz-checksum-crc32")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(c.get(format!("{}/tr-bkt/k", url)).send().await.unwrap().text().await.unwrap(), "hello world");
}

/// Above 4 MiB the chunked body is decoded and written as it arrives (#36); the signature
/// chain is checked the same way, and a tampered chunk stores nothing.
#[tokio::test]
async fn a_large_signed_chunked_put_is_streamed_and_still_checked() {
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig { credentials: Some((AK.into(), SK.into())), allow_anonymous: true };
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("http://{}/big-bkt", host)).send().await.unwrap().status(), StatusCode::OK);
    let chunks: Vec<Vec<u8>> = (0..3).map(|i| (0..(2 << 20)).map(|j| ((j * 7 + i * 13) % 251) as u8).collect()).collect();
    let want: Vec<u8> = chunks.concat();

    let before = state.work.snapshot();
    let res = chunked_put(&c, &host, "/big-bkt/good", &chunks, false).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await.unwrap());
    let d = state.work.snapshot().since(&before);
    assert!(d.disk_writes > 2, "written in pieces as it arrived: {:?}", d);
    assert_eq!((d.payload_copies, d.payload_copy_bytes), (1, want.len() as u64), "one copy: no collected body, no decode buffer");
    let got = c.get(format!("http://{}/big-bkt/good", host)).send().await.unwrap().bytes().await.unwrap();
    assert!(got[..] == want[..]);

    let res = chunked_put(&c, &host, "/big-bkt/bad", &chunks, true).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert_eq!(c.get(format!("http://{}/big-bkt/bad", host)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
}

#[derive(Clone, Copy)]
enum TrailerMode {
    Valid,
    TamperTrailerValue,
    MissingTrailerSignature,
    MalformedTrailerSignature,
    DuplicateTrailerSignature,
    ExtraUnsignedTrailerBefore,
    ExtraUnsignedTrailerAfter,
    MinioGoLfValid,
    MinioGoLfTamper,
    MinioGoLfMissingSig,
    MinioGoLfSmuggledAfterBlank,
}

fn chunked_trailer_put(
    c: &reqwest::Client,
    host: &str,
    path: &str,
    chunks: &[Vec<u8>],
    trailer_name: &str,
    trailer_value: &str,
    mode: TrailerMode,
) -> reqwest::RequestBuilder {
    let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let decoded: usize = chunks.iter().map(|c| c.len()).sum();
    let canonical = format!(
        "PUT\n{}\n\ncontent-encoding:aws-chunked\nhost:{}\nx-amz-content-sha256:STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER\nx-amz-date:{}\nx-amz-decoded-content-length:{}\nx-amz-trailer:{}\n\ncontent-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-trailer\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
        path, host, date, decoded, trailer_name
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let cache = SigV4KeyCache::new();
    let sign_fn = |sts: &str| compute_sigv4_signature(&cache, SK, &date[..8], "us-east-1", "s3", sts);
    let seed = sign_fn(&format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        date,
        scope,
        sha256_hex(canonical.as_bytes())
    ));
    let mut prev = seed.clone();
    let mut body = Vec::new();
    let empty = sha256_hex(b"");
    for chunk in chunks.iter().chain(std::iter::once(&Vec::new())) {
        let sig = sign_fn(&format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
            date,
            scope,
            prev,
            empty,
            sha256_hex(chunk)
        ));
        body.extend_from_slice(format!("{:x};chunk-signature={}\r\n", chunk.len(), sig).as_bytes());
        body.extend_from_slice(chunk);
        if !chunk.is_empty() {
            body.extend_from_slice(b"\r\n");
        }
        prev = sig;
    }

    let canon_trailer = format!("{}:{}\n", trailer_name.to_ascii_lowercase(), trailer_value.trim());
    let t_sig = sign_fn(&format!(
        "AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}",
        date,
        scope,
        prev,
        sha256_hex(canon_trailer.as_bytes())
    ));

    let sent_value = if matches!(mode, TrailerMode::TamperTrailerValue | TrailerMode::MinioGoLfTamper) {
        "BBBBBB=="
    } else {
        trailer_value
    };
    if matches!(mode, TrailerMode::ExtraUnsignedTrailerBefore) {
        body.extend_from_slice(b"x-amz-extra:rogue\r\n");
    }
    match mode {
        TrailerMode::MinioGoLfValid => {
            body.extend_from_slice(format!("{}:{}\n\r\n", trailer_name, sent_value).as_bytes());
            body.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n\r\n", t_sig).as_bytes());
        }
        TrailerMode::MinioGoLfTamper => {
            body.extend_from_slice(format!("{}:{}\n\r\n", trailer_name, sent_value).as_bytes());
            body.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n\r\n", t_sig).as_bytes());
        }
        TrailerMode::MinioGoLfMissingSig => {
            body.extend_from_slice(format!("{}:{}\n\r\n\r\n", trailer_name, sent_value).as_bytes());
        }
        TrailerMode::MinioGoLfSmuggledAfterBlank => {
            body.extend_from_slice(format!("{}:{}\n\r\n", trailer_name, sent_value).as_bytes());
            body.extend_from_slice(b"x-amz-evil:1\r\n\r\n");
        }
        _ => {
            body.extend_from_slice(format!("{}:{}\r\n", trailer_name, sent_value).as_bytes());
            match mode {
                TrailerMode::MissingTrailerSignature => {}
                TrailerMode::MalformedTrailerSignature => {
                    body.extend_from_slice(b"x-amz-trailer-signature:not-64-hex\r\n");
                }
                TrailerMode::DuplicateTrailerSignature => {
                    body.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n", t_sig).as_bytes());
                    body.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n", t_sig).as_bytes());
                }
                TrailerMode::ExtraUnsignedTrailerAfter => {
                    body.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n", t_sig).as_bytes());
                    body.extend_from_slice(b"x-amz-extra:rogue\r\n");
                }
                TrailerMode::Valid | TrailerMode::TamperTrailerValue | TrailerMode::ExtraUnsignedTrailerBefore => {
                    body.extend_from_slice(format!("x-amz-trailer-signature:{}\r\n", t_sig).as_bytes());
                }
                _ => unreachable!(),
            }
            body.extend_from_slice(b"\r\n");
        }
    }

    c.put(format!("http://{}{}", host, path))
        .header("x-amz-date", date)
        .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", decoded.to_string())
        .header("content-encoding", "aws-chunked")
        .header("x-amz-trailer", trailer_name)
        .header(
            "authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-trailer,Signature={}",
                AK, scope, seed
            ),
        )
        .body(body)
}

#[tokio::test]
async fn signed_trailer_put_accepts_valid_and_rejects_tampered_missing_malformed_and_extra_trailers() {
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig {
        credentials: Some((AK.into(), SK.into())),
        allow_anonymous: true,
    };
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, state).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("http://{}/trl-sig-bkt", host)).send().await.unwrap().status(), StatusCode::OK);

    let chunks = vec![vec![b'a'; 8192], vec![b'b'; 123]];
    let want: Vec<u8> = chunks.concat();
    let mut crc = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Crc32);
    crc.update(&want);
    let good_crc = crc.finish_base64();
    let res = chunked_trailer_put(
        &c,
        &host,
        "/trl-sig-bkt/good",
        &chunks,
        "x-amz-checksum-crc32",
        &good_crc,
        TrailerMode::Valid,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await.unwrap());
    let got = c.get(format!("http://{}/trl-sig-bkt/good", host)).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(got.as_ref(), want.as_slice());

    let cases = [
        ("tamper", TrailerMode::TamperTrailerValue, StatusCode::FORBIDDEN, "SignatureDoesNotMatch"),
        ("missing", TrailerMode::MissingTrailerSignature, StatusCode::BAD_REQUEST, "InvalidRequest"),
        ("malformed", TrailerMode::MalformedTrailerSignature, StatusCode::BAD_REQUEST, "InvalidRequest"),
        ("dup", TrailerMode::DuplicateTrailerSignature, StatusCode::BAD_REQUEST, "InvalidRequest"),
        ("extra-before", TrailerMode::ExtraUnsignedTrailerBefore, StatusCode::FORBIDDEN, "SignatureDoesNotMatch"),
        ("extra-after", TrailerMode::ExtraUnsignedTrailerAfter, StatusCode::FORBIDDEN, "SignatureDoesNotMatch"),
    ];
    for (name, mode, status, code) in cases {
        let key = format!("/trl-sig-bkt/{}", name);
        let res = chunked_trailer_put(&c, &host, &key, &chunks, "x-amz-checksum-crc32", "AAAAAA==", mode)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), status, "case {}", name);
        let body = res.text().await.unwrap();
        assert!(body.contains(code), "case {} body={}", name, body);
        assert_eq!(c.get(format!("http://{}{}", host, key)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    }

    // Streamed >4 MiB PUT also enforces the trailer signature at end of stream.
    let big_chunks: Vec<Vec<u8>> = (0..3).map(|i| vec![(i + 1) as u8; ((STREAM_PUT_MIN as usize) / 2).min(2 << 20) + 100]).collect();
    let big_want: Vec<u8> = big_chunks.concat();
    assert!(big_want.len() as u64 > STREAM_PUT_MIN);
    let mut big_crc = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Crc32);
    big_crc.update(&big_want);
    let big_crc_b64 = big_crc.finish_base64();
    let res = chunked_trailer_put(&c, &host, "/trl-sig-bkt/big-good", &big_chunks, "x-amz-checksum-crc32", &big_crc_b64, TrailerMode::Valid)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await.unwrap());
    let big_got = c.get(format!("http://{}/trl-sig-bkt/big-good", host)).send().await.unwrap().bytes().await.unwrap();
    assert!(big_got.as_ref() == big_want.as_slice());

    let res = chunked_trailer_put(&c, &host, "/trl-sig-bkt/big-tamper", &big_chunks, "x-amz-checksum-crc32", "AAAAAA==", TrailerMode::TamperTrailerValue)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert_eq!(c.get(format!("http://{}/trl-sig-bkt/big-tamper", host)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
}

#[test]
fn known_vector_from_aws_sdk_is_accepted_and_tampering_rejected() {
    let raw_headers = include_str!("fixtures/sigv4_trailer/put_crc32.headers");
    let raw_body: &[u8] = include_bytes!("fixtures/sigv4_trailer/put_crc32.body");

    let mut headers = HeaderMap::new();
    for line in raw_headers.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let (k, v) = line.split_once(':').unwrap();
        headers.insert(
            HeaderName::from_bytes(k.as_bytes()).unwrap(),
            HeaderValue::from_str(v).unwrap(),
        );
    }

    // Cross-check the fixture signatures against the official aws-sigv4 crate.
    let identity: Identity = Credentials::new(DOC_AK, DOC_SK, None, None, "vector").into();
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    settings.signature_location = SignatureLocation::Headers;
    let sign_time = UNIX_EPOCH + Duration::from_secs(1_796_083_200); // 2026-12-01T00:00:00Z
    let params: aws_sigv4::http_request::SigningParams = v4::SigningParams::builder()
        .identity(&identity)
        .region("us-east-1")
        .name("s3")
        .time(sign_time)
        .settings(settings)
        .build()
        .unwrap()
        .into();
    let payload = bytes::Bytes::from_static(b"hello trailer vector");
    let signable = SignableRequest::new(
        "PUT",
        "http://127.0.0.1:9000/vec-bkt/hello.txt",
        [
            ("content-encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", "20"),
            ("x-amz-trailer", "x-amz-checksum-crc32"),
        ]
        .into_iter(),
        SignableBody::StreamingSignedPayloadTrailer,
    )
    .unwrap();
    let (_instr, seed_sig) = sign(signable, &params).unwrap().into_parts();
    assert_eq!(seed_sig, "3a6a11fa1c157527fdf9160b60f9b46edbf5afa1ad76b3ea8b2922ac1f14d9f5");

    let v4_params = match &params {
        aws_sigv4::http_request::SigningParams::V4(p) => p,
        _ => panic!("expected v4 params"),
    };
    let ((), c1_sig) = v4::sign_chunk(&payload, &seed_sig, v4_params).unwrap().into_parts();
    let ((), c0_sig) = v4::sign_chunk(&bytes::Bytes::new(), &c1_sig, v4_params).unwrap().into_parts();
    let mut trailer_headers = aws_smithy_runtime_api::http::Headers::new();
    trailer_headers.insert("x-amz-checksum-crc32", "LePrVQ==");
    let ((), t_sig) = v4::sign_trailer(&trailer_headers, &c0_sig, v4_params).unwrap().into_parts();
    let expected_body = format!(
        "{:x};chunk-signature={}\r\nhello trailer vector\r\n0;chunk-signature={}\r\nx-amz-checksum-crc32:LePrVQ==\r\nx-amz-trailer-signature:{}\r\n\r\n",
        payload.len(),
        c1_sig,
        c0_sig,
        t_sig
    );
    assert_eq!(raw_body, expected_body.as_bytes());

    let cfg = AuthConfig {
        credentials: Some((DOC_AK.into(), DOC_SK.into())),
        allow_anonymous: false,
    };
    let cache = SigV4KeyCache::new();
    assert_eq!(
        authenticate(&cfg, &cache, "PUT", "/vec-bkt/hello.txt", "", &headers, 1_796_083_200),
        Ok(())
    );
    let mut verifier = ChunkVerifier::for_request(&cfg, &headers).expect("trailer verifier");
    let decoded = decode_aws_chunked_with_check(raw_body, |ev: ChunkCheck<'_>| verifier.check_event(&cache, ev)).unwrap();
    assert_eq!(decoded.as_ref(), b"hello trailer vector");

    // Flip 1 character in the trailing checksum value -> SignatureDoesNotMatch.
    let mut tampered = raw_body.to_vec();
    let pos = tampered.windows(b"LePrVQ==".len()).position(|w| w == b"LePrVQ==").unwrap();
    tampered[pos] = b'M';
    let mut verifier2 = ChunkVerifier::for_request(&cfg, &headers).unwrap();
    let err = decode_aws_chunked_with_check(&tampered, |ev: ChunkCheck<'_>| verifier2.check_event(&cache, ev)).unwrap_err();
    assert_eq!(err, "SignatureDoesNotMatch");
}

#[tokio::test]
async fn minio_go_lf_trailer_wire_format_signed_and_unsigned() {
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig {
        credentials: Some((AK.into(), SK.into())),
        allow_anonymous: true,
    };
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, state).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("http://{}/mgo-bkt", host)).send().await.unwrap().status(), StatusCode::OK);

    let chunks = vec![vec![b'x'; 4096], vec![b'y'; 55]];
    let want: Vec<u8> = chunks.concat();
    let mut crc = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Crc32);
    crc.update(&want);
    let good_crc = crc.finish_base64();

    // Signed STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER with minio-go's LF+\r\n+sig+\r\n\r\n framing.
    let res = chunked_trailer_put(&c, &host, "/mgo-bkt/signed-good", &chunks, "x-amz-checksum-crc32", &good_crc, TrailerMode::MinioGoLfValid)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await.unwrap());
    let got = c.get(format!("http://{}/mgo-bkt/signed-good", host)).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(got.as_ref(), want.as_slice());

    // Tampered trailer value in minio-go LF framing -> 403 SignatureDoesNotMatch.
    let res = chunked_trailer_put(&c, &host, "/mgo-bkt/signed-tamper", &chunks, "x-amz-checksum-crc32", "AAAAAA==", TrailerMode::MinioGoLfTamper)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert!(res.text().await.unwrap().contains("SignatureDoesNotMatch"));
    assert_eq!(c.get(format!("http://{}/mgo-bkt/signed-tamper", host)).send().await.unwrap().status(), StatusCode::NOT_FOUND);

    // Missing trailer signature in minio-go LF framing -> 400 InvalidRequest.
    let res = chunked_trailer_put(&c, &host, "/mgo-bkt/signed-nosig", &chunks, "x-amz-checksum-crc32", "AAAAAA==", TrailerMode::MinioGoLfMissingSig)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert!(res.text().await.unwrap().contains("InvalidRequest"));
    assert_eq!(c.get(format!("http://{}/mgo-bkt/signed-nosig", host)).send().await.unwrap().status(), StatusCode::NOT_FOUND);

    // Smuggled header after blank line -> 400 InvalidRequest.
    let res = chunked_trailer_put(&c, &host, "/mgo-bkt/signed-smuggle", &chunks, "x-amz-checksum-crc32", "AAAAAA==", TrailerMode::MinioGoLfSmuggledAfterBlank)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert!(res.text().await.unwrap().contains("InvalidRequest"));
    assert_eq!(c.get(format!("http://{}/mgo-bkt/signed-smuggle", host)).send().await.unwrap().status(), StatusCode::NOT_FOUND);

    // Unsigned STREAMING-UNSIGNED-PAYLOAD-TRAILER with minio-go's LF+\r\n\r\n framing -> 200 OK.
    let mut hw_crc = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Crc32);
    hw_crc.update(b"hello world");
    let hw_crc_b64 = hw_crc.finish_base64();
    let unsigned_body = format!("5\r\nhello\r\n6\r\n world\r\n0\r\nx-amz-checksum-crc32:{}\n\r\n\r\n", hw_crc_b64);
    let res = c
        .put(format!("http://{}/mgo-bkt/unsigned-good", host))
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("content-encoding", "aws-chunked")
        .header("x-amz-decoded-content-length", "11")
        .header("x-amz-trailer", "x-amz-checksum-crc32")
        .body(unsigned_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await.unwrap());
    assert_eq!(c.get(format!("http://{}/mgo-bkt/unsigned-good", host)).send().await.unwrap().text().await.unwrap(), "hello world");

    // Byte-by-byte ChunkedDecoder::push check for both unsigned and signed minio-go wire formats.
    let mut out = Vec::new();
    let mut dec = ChunkedDecoder::with_check(|ev| match ev {
        ChunkCheck::Trailers(t) => {
            assert_eq!(t, &[("x-amz-checksum-crc32".to_string(), hw_crc_b64.clone())]);
            Ok(())
        }
        ChunkCheck::Chunk { .. } => Ok(()),
    });
    for b in unsigned_body.as_bytes() {
        dec.push(&[*b], &mut |d| {
            out.extend_from_slice(d);
            Ok::<(), ()>(())
        })
        .unwrap();
    }
    dec.finish().unwrap();
    assert_eq!(out, b"hello world");

    // Signed byte-by-byte using aws-sigv4 known vector rewritten into minio-go LF trailer framing.
    let raw_headers = include_str!("fixtures/sigv4_trailer/put_crc32.headers");
    let mut headers = HeaderMap::new();
    for line in raw_headers.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let (k, v) = line.split_once(':').unwrap();
        headers.insert(HeaderName::from_bytes(k.as_bytes()).unwrap(), HeaderValue::from_str(v).unwrap());
    }
    let identity: Identity = Credentials::new(DOC_AK, DOC_SK, None, None, "vector").into();
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    settings.signature_location = SignatureLocation::Headers;
    let params: aws_sigv4::http_request::SigningParams = v4::SigningParams::builder()
        .identity(&identity)
        .region("us-east-1")
        .name("s3")
        .time(UNIX_EPOCH + Duration::from_secs(1_796_083_200))
        .settings(settings)
        .build()
        .unwrap()
        .into();
    let payload = bytes::Bytes::from_static(b"hello trailer vector");
    let signable = SignableRequest::new(
        "PUT",
        "http://127.0.0.1:9000/vec-bkt/hello.txt",
        [
            ("content-encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", "20"),
            ("x-amz-trailer", "x-amz-checksum-crc32"),
        ]
        .into_iter(),
        SignableBody::StreamingSignedPayloadTrailer,
    )
    .unwrap();
    let (_instr, seed_sig) = sign(signable, &params).unwrap().into_parts();
    let v4_params = match &params {
        aws_sigv4::http_request::SigningParams::V4(p) => p,
        _ => panic!("expected v4 params"),
    };
    let ((), c1_sig) = v4::sign_chunk(&payload, &seed_sig, v4_params).unwrap().into_parts();
    let ((), c0_sig) = v4::sign_chunk(&bytes::Bytes::new(), &c1_sig, v4_params).unwrap().into_parts();
    let mut th = aws_smithy_runtime_api::http::Headers::new();
    th.insert("x-amz-checksum-crc32", "LePrVQ==");
    let ((), t_sig) = v4::sign_trailer(&th, &c0_sig, v4_params).unwrap().into_parts();
    let minio_signed_wire = format!(
        "{:x};chunk-signature={}\r\nhello trailer vector\r\n0;chunk-signature={}\r\nx-amz-checksum-crc32:LePrVQ==\n\r\nx-amz-trailer-signature:{}\r\n\r\n",
        payload.len(),
        c1_sig,
        c0_sig,
        t_sig
    );
    let cfg = AuthConfig { credentials: Some((DOC_AK.into(), DOC_SK.into())), allow_anonymous: false };
    let cache = SigV4KeyCache::new();
    let mut verifier = ChunkVerifier::for_request(&cfg, &headers).unwrap();
    let mut signed_out = Vec::new();
    let mut sdec = ChunkedDecoder::with_check(|ev| verifier.check_event(&cache, ev));
    for b in minio_signed_wire.as_bytes() {
        sdec.push(&[*b], &mut |d| {
            signed_out.extend_from_slice(d);
            Ok::<(), ()>(())
        })
        .unwrap();
    }
    sdec.finish().unwrap();
    assert_eq!(signed_out, b"hello trailer vector");
}
