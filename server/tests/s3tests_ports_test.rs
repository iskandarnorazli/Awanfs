//! Ports of the five ceph s3-tests that no correct S3 server can pass as written (#644,
//! owner decision Option A: issuecomment-7381121242).
//!
//! Covers:
//! - `test_headers::test_object_create_bad_authorization_empty`
//! - `test_headers::test_object_create_bad_authorization_none`
//! - `test_headers::test_bucket_create_bad_authorization_empty`
//! - `test_headers::test_bucket_create_bad_authorization_none`
//! - `test_s3::test_bucket_policy_put_obj_request_obj_tag`
//!
//! In `test_headers.py`, the four `bad_authorization_{empty,none}` tests register a `before-call`
//! hook in botocore, which signs afterwards and overwrites or restores `Authorization`, so the
//! server receives a valid signed request. These ports send the intended header state directly:
//! - Empty `Authorization: ""` (`*_bad_authorization_empty`): AwanFS rejects a present-but-malformed
//!   header in `authenticate_with` with 400 `AuthorizationHeaderMalformed` (matching
//!   `sigv2_ports_test.rs`; the suite expected 403 against RGW).
//! - Missing `Authorization` (`*_bad_authorization_none`): AwanFS treats the request as
//!   `Principal::Anonymous` and rejects it with 403 `AccessDenied`.
//!
//! In `test_s3.py`, `test_bucket_policy_put_obj_request_obj_tag` registers `x-amz-tagging` on
//! `client` while calling `put_object` with `alt_client`, so the request arrives untagged. The
//! port sends the tag header on the `alt` client's request.

use reqwest::{Method, StatusCode};
use s3_server::iam::ReloadingIam;
use s3_server::request_log::clf_time;
use s3_server::{
    compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
    SigV4KeyCache,
};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const AK_ROOT: &str = "AKROOTPORTED6440000";
const SK_ROOT: &str = "root-secret-ported-644-000000000000";
const AK_ALT: &str = "AKALTPORTED64400000";
const SK_ALT: &str = "alt-secret-ported-644-0000000000000";

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("awanfs_port644_{}_{}_{}", name, std::process::id(), nanos));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn amz_date(secs: u64) -> String {
    let t = clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20])
}

fn signed_headers(
    c: &reqwest::Client,
    ak: &str,
    sk: &str,
    method: Method,
    host: &str,
    path_and_query: &str,
    extra: &[(&str, &str)],
    body: &[u8],
) -> reqwest::RequestBuilder {
    let (path, query) = path_and_query.split_once('?').unwrap_or((path_and_query, ""));
    let mut q: Vec<(String, String)> = query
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
    let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let hash = sha256_hex(body);
    let mut hdrs: Vec<(String, String)> = vec![
        ("host".to_string(), host.to_string()),
        ("x-amz-content-sha256".to_string(), hash.clone()),
        ("x-amz-date".to_string(), date.clone()),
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
        method.as_str(),
        path,
        canonical_query,
        canonical_headers,
        signed_names,
        hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", date, scope, sha256_hex(canonical.as_bytes()));
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), sk, &date[..8], "us-east-1", "s3", &sts);
    let mut req = c
        .request(method, format!("http://{}{}", host, path_and_query))
        .header("x-amz-date", date)
        .header("x-amz-content-sha256", hash)
        .header(
            "authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={},Signature={}",
                ak, scope, signed_names, sig
            ),
        );
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    req.body(body.to_vec())
}

fn signed(
    c: &reqwest::Client,
    ak: &str,
    sk: &str,
    method: Method,
    host: &str,
    path_and_query: &str,
    body: &[u8],
) -> reqwest::RequestBuilder {
    signed_headers(c, ak, sk, method, host, path_and_query, &[], body)
}

async fn spawn_server(dir: Option<&std::path::Path>) -> (String, s3_server::ServerHandle) {
    let mut st = match dir {
        Some(d) => {
            let cfg = format!(
                "[[users]]\nname = \"alt\"\naccount = \"alt\"\nid = \"alt-id\"\ndisplay_name = \"alt\"\nemail = \"alt@example.com\"\naccess_key = \"{}\"\nsecret_key = \"{}\"\npolicy = '{{\"Statement\": {{\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": \"*\"}}}}'\n",
                AK_ALT, SK_ALT
            );
            let p = d.join("users.toml");
            std::fs::write(&p, cfg).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            let iam = ReloadingIam::open(&p).unwrap();
            let s = S3ServiceState::with_data_dir(d);
            *s.iam.write() = Some(iam);
            s
        }
        None => S3ServiceState::new(),
    };
    st.auth = AuthConfig {
        credentials: Some((AK_ROOT.to_string(), SK_ROOT.to_string())),
        allow_anonymous: false,
    };
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    (handle.local_addr.to_string(), handle)
}

fn code(xml: &str) -> &str {
    xml.split("<Code>").nth(1).and_then(|s| s.split("</Code>").next()).unwrap_or("")
}

async fn assert_put_refused(
    c: &reqwest::Client,
    host: &str,
    path: &str,
    body: &'static [u8],
    auth_header: Option<&str>,
    want_status: StatusCode,
    want_code: &str,
) {
    let mut req = c.put(format!("http://{}{}", host, path)).body(body);
    if let Some(val) = auth_header {
        req = req.header("authorization", val);
    }
    let res = req.send().await.unwrap();
    let status = res.status();
    let xml = res.text().await.unwrap();
    assert_eq!((status, code(&xml)), (want_status, want_code), "{}", xml);
}

#[tokio::test]
async fn test_object_create_bad_authorization_empty() {
    let (host, _h) = spawn_server(None).await;
    let c = reqwest::Client::new();
    let st = signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &host, "/port644-obj-empty", b"")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(st, StatusCode::OK);

    assert_put_refused(
        &c,
        &host,
        "/port644-obj-empty/foo",
        b"bar",
        Some(""),
        StatusCode::BAD_REQUEST,
        "AuthorizationHeaderMalformed",
    )
    .await;

    let get_st = signed(&c, AK_ROOT, SK_ROOT, Method::GET, &host, "/port644-obj-empty/foo", b"")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(get_st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_object_create_bad_authorization_none() {
    let (host, _h) = spawn_server(None).await;
    let c = reqwest::Client::new();
    let st = signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &host, "/port644-obj-none", b"")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(st, StatusCode::OK);

    assert_put_refused(
        &c,
        &host,
        "/port644-obj-none/foo",
        b"bar",
        None,
        StatusCode::FORBIDDEN,
        "AccessDenied",
    )
    .await;

    let get_st = signed(&c, AK_ROOT, SK_ROOT, Method::GET, &host, "/port644-obj-none/foo", b"")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(get_st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_bucket_create_bad_authorization_empty() {
    let (host, _h) = spawn_server(None).await;
    let c = reqwest::Client::new();

    assert_put_refused(
        &c,
        &host,
        "/port644-bkt-empty",
        b"",
        Some(""),
        StatusCode::BAD_REQUEST,
        "AuthorizationHeaderMalformed",
    )
    .await;

    let head_st = signed(&c, AK_ROOT, SK_ROOT, Method::HEAD, &host, "/port644-bkt-empty", b"")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(head_st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_bucket_create_bad_authorization_none() {
    let (host, _h) = spawn_server(None).await;
    let c = reqwest::Client::new();

    assert_put_refused(
        &c,
        &host,
        "/port644-bkt-none",
        b"",
        None,
        StatusCode::FORBIDDEN,
        "AccessDenied",
    )
    .await;

    let head_st = signed(&c, AK_ROOT, SK_ROOT, Method::HEAD, &host, "/port644-bkt-none", b"")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(head_st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_bucket_policy_put_obj_request_obj_tag() {
    let dir = TempDir::new("req_obj_tag");
    let (host, _h) = spawn_server(Some(&dir.0)).await;
    let c = reqwest::Client::new();

    assert_eq!(
        signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &host, "/port644-tag-bkt", b"")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": "*",
            "Action": "s3:PutObject",
            "Resource": "arn:aws:s3:::port644-tag-bkt/*",
            "Condition": {
                "StringEquals": {
                    "s3:RequestObjectTag/security": "public"
                }
            }
        }]
    })
    .to_string();
    assert_eq!(
        signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &host, "/port644-tag-bkt?policy", policy.as_bytes())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );

    // Untagged PUT by alt is denied.
    let res = signed(&c, AK_ALT, SK_ALT, Method::PUT, &host, "/port644-tag-bkt/testobj", b"testobj")
        .send()
        .await
        .unwrap();
    let st = res.status();
    let xml = res.text().await.unwrap();
    assert_eq!((st, code(&xml)), (StatusCode::FORBIDDEN, "AccessDenied"), "{}", xml);

    // Wrong tag value PUT by alt is denied.
    let res = signed_headers(
        &c,
        AK_ALT,
        SK_ALT,
        Method::PUT,
        &host,
        "/port644-tag-bkt/testobj",
        &[("x-amz-tagging", "security=private")],
        b"testobj",
    )
    .send()
    .await
    .unwrap();
    let st = res.status();
    let xml = res.text().await.unwrap();
    assert_eq!((st, code(&xml)), (StatusCode::FORBIDDEN, "AccessDenied"), "{}", xml);

    // Tagged PUT with security=public by alt is allowed.
    let res = signed_headers(
        &c,
        AK_ALT,
        SK_ALT,
        Method::PUT,
        &host,
        "/port644-tag-bkt/testobj",
        &[("x-amz-tagging", "security=public")],
        b"testobj",
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Verify stored tag via owner GET ?tagging.
    let tag_res = signed(&c, AK_ROOT, SK_ROOT, Method::GET, &host, "/port644-tag-bkt/testobj?tagging", b"")
        .send()
        .await
        .unwrap();
    assert_eq!(tag_res.status(), StatusCode::OK);
    let tag_xml = tag_res.text().await.unwrap();
    assert!(tag_xml.contains("<Key>security</Key>") && tag_xml.contains("<Value>public</Value>"), "{}", tag_xml);
}
