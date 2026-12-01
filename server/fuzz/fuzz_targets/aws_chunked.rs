#![no_main]
//! aws-chunked decoder (chunks + trailers): never panics; what it decodes is never longer than its input.
use hyper::header::{HeaderMap, HeaderValue};
use libfuzzer_sys::fuzz_target;
use s3_server::{AuthConfig, ChunkVerifier, SigV4KeyCache};

fuzz_target!(|data: &[u8]| {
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
});
