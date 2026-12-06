//! #645: what botocore sends when a client sets a `Date` header (ceph s3-tests
//! `test_headers::test_object_create_date_and_amz_date` and
//! `test_object_create_amz_date_and_no_date`): it deletes `X-Amz-Date`, sets
//! `Date: <RFC 2822, UTC as -0000>` and signs `date` in its place. AwanFS answered 400
//! `AuthorizationHeaderMalformed` because its SigV4 date reader took only `GMT`.

use reqwest::StatusCode;
use s3_server::precondition::format_http_date;
use s3_server::{compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState, SigV4KeyCache};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const AK: &str = "AKDATEHEADER6450000";
const SK: &str = "date-header-secret-645-000000000000";

fn iso_basic(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    format!("{:04}{:02}{:02}T{:02}{:02}{:02}Z", y, m, d, rem / 3600, rem % 3600 / 60, rem % 60)
}

/// A PUT signed the way botocore signs it when the caller set a `Date` header: `date` is a
/// signed header carrying `date_value`, and there is no `x-amz-date`.
fn put_signed_with_date(c: &reqwest::Client, host: &str, path: &str, body: &[u8], secs: u64, date_value: &str) -> reqwest::RequestBuilder {
    let iso = iso_basic(secs);
    let hash = sha256_hex(body);
    let canonical = format!(
        "PUT\n{}\n\ndate:{}\nhost:{}\nx-amz-content-sha256:{}\n\ndate;host;x-amz-content-sha256\n{}",
        path, date_value, host, hash, hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &iso[..8]);
    let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", iso, scope, sha256_hex(canonical.as_bytes()));
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), SK, &iso[..8], "us-east-1", "s3", &sts);
    c.put(format!("http://{}{}", host, path))
        .header("date", date_value)
        .header("x-amz-content-sha256", hash)
        .header(
            "authorization",
            format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=date;host;x-amz-content-sha256,Signature={}", AK, scope, sig),
        )
        .body(body.to_vec())
}

fn get_signed_with_date(c: &reqwest::Client, host: &str, path: &str, secs: u64, date_value: &str) -> reqwest::RequestBuilder {
    let iso = iso_basic(secs);
    let hash = sha256_hex(b"");
    let canonical = format!(
        "GET\n{}\n\ndate:{}\nhost:{}\nx-amz-content-sha256:{}\n\ndate;host;x-amz-content-sha256\n{}",
        path, date_value, host, hash, hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &iso[..8]);
    let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", iso, scope, sha256_hex(canonical.as_bytes()));
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), SK, &iso[..8], "us-east-1", "s3", &sts);
    c.get(format!("http://{}{}", host, path))
        .header("date", date_value)
        .header("x-amz-content-sha256", hash)
        .header(
            "authorization",
            format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=date;host;x-amz-content-sha256,Signature={}", AK, scope, sig),
        )
}

#[tokio::test]
async fn botocore_date_header_with_minus_0000_is_accepted() {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_645_{}_{}", std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    let mut st = S3ServiceState::with_data_dir(&dir);
    st.auth = AuthConfig { credentials: Some((AK.to_string(), SK.to_string())), allow_anonymous: false };
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();

    let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let gmt = format_http_date(secs);
    // email.utils.formatdate(epoch) without usegmt: "Thu, 03 Dec 2026 18:26:34 -0000".
    let rfc2822 = gmt.strip_suffix("GMT").unwrap().to_string() + "-0000";

    let r = put_signed_with_date(&c, &host, "/date-hdr-645", b"", secs, &gmt).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::OK, "bucket with a GMT Date header: {}", r.text().await.unwrap());

    // test_object_create_date_and_amz_date and test_object_create_amz_date_and_no_date both reach
    // the server as this request.
    let r = put_signed_with_date(&c, &host, "/date-hdr-645/obj", b"bar", secs, &rfc2822).send().await.unwrap();
    let status = r.status();
    assert_eq!(status, StatusCode::OK, "PUT with Date: {}: {}", rfc2822, r.text().await.unwrap());

    let r = get_signed_with_date(&c, &host, "/date-hdr-645/obj", secs, &rfc2822).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"bar");

    // A non-UTC offset stays refused (owner decision: UTC forms only).
    let plus8 = gmt.strip_suffix("GMT").unwrap().to_string() + "+0800";
    let r = put_signed_with_date(&c, &host, "/date-hdr-645/obj2", b"x", secs, &plus8).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert!(r.text().await.unwrap().contains("AuthorizationHeaderMalformed"));

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
