//! #153: `PUT`/`GET /<bucket>?logging`, plain S3. The setting is stored and checked against the
//! target bucket's policy (the logging service, `logging.s3.amazonaws.com`, must be allowed
//! `s3:PutObject` on `<target>/<prefix>` for this source); no log objects are written yet.

use reqwest::Method;
use reqwest::StatusCode;
use s3_server::iam::ReloadingIam;
use s3_server::request_log::clf_time;
use s3_server::{compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState, SigV4KeyCache};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const AK_ROOT: &str = "AKROOTLOGGING1530000";
const SK_ROOT: &str = "root-secret-logging-153-00000000000";
const AK_ALT: &str = "AKALTLOGGING15300000";
const SK_ALT: &str = "alt-secret-logging-153-000000000000";

fn amz_date(secs: u64) -> String {
    let t = clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20])
}

fn signed(c: &reqwest::Client, ak: &str, sk: &str, method: Method, host: &str, path_and_query: &str, body: &[u8]) -> reqwest::RequestBuilder {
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
    let canonical_query = q.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join("&");
    let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let hash = sha256_hex(body);
    let canonical = format!(
        "{}\n{}\n{}\nhost:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n\nhost;x-amz-content-sha256;x-amz-date\n{}",
        method.as_str(), path, canonical_query, host, hash, date, hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", date, scope, sha256_hex(canonical.as_bytes()));
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), sk, &date[..8], "us-east-1", "s3", &sts);
    c.request(method, format!("http://{}{}", host, path_and_query))
        .header("x-amz-date", date)
        .header("x-amz-content-sha256", hash)
        .header(
            "authorization",
            format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=host;x-amz-content-sha256;x-amz-date,Signature={}", ak, scope, sig),
        )
        .body(body.to_vec())
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_153_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn spawn_server_with_state(dir: &Path) -> (String, Arc<S3ServiceState>, s3_server::ServerHandle) {
    let cfg = format!(
        "[[users]]\nname = \"alt\"\naccount = \"alt\"\nid = \"alt\"\ndisplay_name = \"alt\"\nemail = \"alt@example.com\"\naccess_key = \"{}\"\nsecret_key = \"{}\"\npolicy = '{{\"Statement\": {{\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": \"*\"}}}}'\n",
        AK_ALT, SK_ALT
    );
    let p = dir.join("users.toml");
    std::fs::write(&p, cfg).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let iam = ReloadingIam::open(&p).unwrap();
    let mut st = S3ServiceState::with_data_dir(dir);
    st.auth = AuthConfig { credentials: Some((AK_ROOT.to_string(), SK_ROOT.to_string())), allow_anonymous: false };
    *st.iam.write() = Some(iam);
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    (handle.local_addr.to_string(), state, handle)
}

async fn spawn_server(dir: &Path) -> (String, s3_server::ServerHandle) {
    let (h, _st, handle) = spawn_server_with_state(dir).await;
    (h, handle)
}

fn status_xml(target: &str, prefix: &str) -> String {
    format!(
        "<BucketLoggingStatus xmlns=\"http://doc.s3.amazonaws.com/2006-03-01\"><LoggingEnabled><TargetBucket>{}</TargetBucket><TargetPrefix>{}</TargetPrefix></LoggingEnabled></BucketLoggingStatus>",
        target, prefix
    )
}

const OFF: &str = "<BucketLoggingStatus xmlns=\"http://doc.s3.amazonaws.com/2006-03-01\"/>";

/// The policy ceph's `_set_log_bucket_policy` puts on a log bucket.
fn log_policy(log_bucket: &str, prefix: &str, src_bucket: &str, src_account: &str) -> String {
    serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "S3ServerAccessLogsPolicy",
            "Effect": "Allow",
            "Principal": {"Service": "logging.s3.amazonaws.com"},
            "Action": ["s3:PutObject"],
            "Resource": format!("arn:aws:s3:::{}/{}", log_bucket, prefix),
            "Condition": {
                "ArnLike": {"aws:SourceArn": format!("arn:aws:s3:::{}", src_bucket)},
                "StringEquals": {"aws:SourceAccount": src_account}
            }
        }]
    })
    .to_string()
}

async fn status(r: reqwest::RequestBuilder) -> (StatusCode, String) {
    let r = r.send().await.unwrap();
    let s = r.status();
    (s, r.text().await.unwrap())
}

// covers: PutBucketLogging
// covers: GetBucketLogging
#[tokio::test]
async fn logging_is_set_checked_read_back_and_removed() {
    let dir = temp_dir("roundtrip");
    let (h, _srv) = spawn_server(&dir).await;
    let c = reqwest::Client::new();
    for b in ["/log-src-153", "/log-dst-153"] {
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
    }

    // Off by default: an empty status, no LoggingEnabled.
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/log-src-153?logging", b"")).await;
    assert_eq!(s, StatusCode::OK);
    assert!(body.contains("BucketLoggingStatus") && !body.contains("LoggingEnabled"), "{}", body);

    // No policy on the target: the logging service may not write there.
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", status_xml("log-dst-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{}", body);
    assert!(body.contains("<Code>AccessDenied</Code>"), "{}", body);

    // A target that does not exist.
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", status_xml("no-such-log-bucket-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{}", body);
    assert!(body.contains("<Code>InvalidTargetBucketForLogging</Code>"), "{}", body);

    // Malformed, and a Ceph extension element.
    for bad in ["<BucketLoggingStatus><LoggingEnabled><TargetPrefix>x</TargetPrefix></LoggingEnabled></BucketLoggingStatus>",
                "<BucketLoggingStatus><LoggingEnabled><TargetBucket>log-dst-153</TargetBucket><LoggingType>Journal</LoggingType></LoggingEnabled></BucketLoggingStatus>",
                "not xml"] {
        let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", bad.as_bytes())).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{}: {}", bad, body);
        assert!(body.contains("<Code>MalformedXML</Code>"), "{}", body);
    }

    // With the policy, it is stored and read back.
    let policy = log_policy("log-dst-153", "log/", "log-src-153", "root");
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-dst-153?policy", policy.as_bytes())).await;
    assert_eq!(s, StatusCode::NO_CONTENT, "{}", body);
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", status_xml("log-dst-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::OK, "{}", body);
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/log-src-153?logging", b"")).await;
    assert_eq!(s, StatusCode::OK);
    assert!(body.contains("<TargetBucket>log-dst-153</TargetBucket>") && body.contains("<TargetPrefix>log/</TargetPrefix>"), "{}", body);

    // A prefix the policy does not cover is refused.
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", status_xml("log-dst-153", "other/").as_bytes())).await;
    assert_eq!(s, StatusCode::FORBIDDEN);

    // An empty status removes it (ceph test_rm_bucket_logging).
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", OFF.as_bytes())).await;
    assert_eq!(s, StatusCode::OK);
    let (_, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/log-src-153?logging", b"")).await;
    assert!(!body.contains("LoggingEnabled"), "{}", body);
    // Removing it again is still 200.
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/log-src-153?logging", OFF.as_bytes())).await;
    assert_eq!(s, StatusCode::OK);
}

/// The checks ceph's test_put_bucket_logging_permissions makes: each wrong part of the policy
/// leaves the logging service unable to write, so the PUT is AccessDenied.
#[tokio::test]
async fn every_wrong_part_of_the_target_policy_is_access_denied() {
    let dir = temp_dir("perm");
    let (h, _srv) = spawn_server(&dir).await;
    let c = reqwest::Client::new();
    for b in ["/perm-src-153", "/perm-dst-153"] {
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
    }
    let good: serde_json::Value = serde_json::from_str(&log_policy("perm-dst-153", "log/", "perm-src-153", "root")).unwrap();
    let mut variants: Vec<(&str, serde_json::Value)> = Vec::new();
    let mut v = good.clone();
    v["Statement"][0]["Principal"] = serde_json::json!({"AWS": "*"});
    variants.push(("any AWS principal, no service", v));
    let mut v = good.clone();
    v["Statement"][0]["Principal"] = serde_json::json!({"Service": "logging.s3.amazonaws.comkaboom"});
    variants.push(("another service", v));
    let mut v = good.clone();
    v["Statement"][0]["Action"] = serde_json::json!(["s3:GetObject"]);
    variants.push(("wrong action", v));
    let mut v = good.clone();
    v["Statement"][0]["Resource"] = serde_json::json!("arn:aws:s3:::perm-dst-153/kaboom");
    variants.push(("wrong resource", v));
    let mut v = good.clone();
    v["Statement"][0]["Condition"]["ArnLike"]["aws:SourceArn"] = serde_json::json!("arn:aws:s3:::kaboom");
    variants.push(("wrong source bucket", v));
    let mut v = good.clone();
    v["Statement"][0]["Condition"]["StringEquals"]["aws:SourceAccount"] = serde_json::json!("kaboom");
    variants.push(("wrong source account", v));
    let mut v = good.clone();
    let mut deny = v["Statement"][0].clone();
    deny["Effect"] = serde_json::json!("Deny");
    v["Statement"].as_array_mut().unwrap().push(deny);
    variants.push(("an explicit deny", v));

    for (what, policy) in variants {
        let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/perm-dst-153?policy", policy.to_string().as_bytes())).await;
        assert_eq!(s, StatusCode::NO_CONTENT, "{}: the policy itself is accepted: {}", what, body);
        let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/perm-src-153?logging", status_xml("perm-dst-153", "log/").as_bytes())).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{}: {}", what, body);
        assert!(body.contains("<Code>AccessDenied</Code>"), "{}: {}", what, body);
    }
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/perm-dst-153?policy", good.to_string().as_bytes())).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/perm-src-153?logging", status_xml("perm-dst-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::OK, "{}", body);
}

/// A logging-service statement never lets a client in: PutObject to the log prefix by the
/// owner, another user and an anonymous client gets the answer it got without the policy.
#[tokio::test]
async fn a_logging_service_statement_grants_no_client_request() {
    let dir = temp_dir("noclient");
    let (h, _srv) = spawn_server(&dir).await;
    let c = reqwest::Client::new();
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/svc-dst-153", b"").send().await.unwrap().status(), StatusCode::OK);
    let probe = |c: reqwest::Client, h: String| async move {
        let root = signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/svc-dst-153/log/x", b"x").send().await.unwrap().status();
        let alt = signed(&c, AK_ALT, SK_ALT, Method::PUT, &h, "/svc-dst-153/log/x", b"x").send().await.unwrap().status();
        let anon = c.put(format!("http://{}/svc-dst-153/log/x", h)).body("x").send().await.unwrap().status();
        (root, alt, anon)
    };
    let before = probe(c.clone(), h.clone()).await;
    let only_service = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": "logging.s3.amazonaws.com"}, "Action": "s3:*", "Resource": "arn:aws:s3:::svc-dst-153/*"}]
    });
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/svc-dst-153?policy", only_service.to_string().as_bytes())).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let after = probe(c.clone(), h.clone()).await;
    assert_eq!(before, after, "(root, alt, anonymous) before and after the service-only policy");
    assert_eq!(after.1, StatusCode::FORBIDDEN, "alt has no grant on root's bucket");
    assert_eq!(after.2, StatusCode::FORBIDDEN, "anonymous has no grant");
    // The policy is not public.
    let (_, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/svc-dst-153?policyStatus", b"")).await;
    assert!(body.contains("<IsPublic>false</IsPublic>"), "{}", body);
}

/// Only the source bucket's owner sets its logging, even when a bucket policy allows
/// s3:PutBucketLogging to others (ceph test_bucket_logging_owner); another account's source
/// bucket may log into this target when the target's policy names it (ceph wildcard test).
#[tokio::test]
async fn only_the_owner_sets_logging_and_another_account_may_log_here_when_allowed() {
    let dir = temp_dir("owner");
    let (h, _srv) = spawn_server(&dir).await;
    let c = reqwest::Client::new();
    for b in ["/own-src-153", "/own-dst-153"] {
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
    }
    assert_eq!(signed(&c, AK_ALT, SK_ALT, Method::PUT, &h, "/own-altsrc-153", b"").send().await.unwrap().status(), StatusCode::OK);
    let allow_alt = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": "s3:PutBucketLogging", "Resource": "arn:aws:s3:::own-src-153"}]
    });
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/own-src-153?policy", allow_alt.to_string().as_bytes())).await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    let two = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            serde_json::from_str::<serde_json::Value>(&log_policy("own-dst-153", "log/", "own-src-153", "root")).unwrap()["Statement"][0].clone(),
            serde_json::from_str::<serde_json::Value>(&log_policy("own-dst-153", "log/", "own-altsrc-153", "alt")).unwrap()["Statement"][0].clone()
        ]
    });
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/own-dst-153?policy", two.to_string().as_bytes())).await;
    assert_eq!(s, StatusCode::NO_CONTENT);

    let (s, body) = status(signed(&c, AK_ALT, SK_ALT, Method::PUT, &h, "/own-src-153?logging", status_xml("own-dst-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::FORBIDDEN, "alt is not own-src-153's owner: {}", body);
    let (s, body) = status(signed(&c, AK_ALT, SK_ALT, Method::PUT, &h, "/own-altsrc-153?logging", status_xml("own-dst-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::OK, "alt's own bucket into root's target, allowed by its policy: {}", body);
    let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/own-src-153?logging", status_xml("own-dst-153", "log/").as_bytes())).await;
    assert_eq!(s, StatusCode::OK);
}

/// The setting survives a restart, and so does its removal.
#[tokio::test]
async fn the_setting_and_its_removal_survive_a_restart() {
    let dir = temp_dir("restart");
    let c = reqwest::Client::new();
    {
        let (h, srv) = spawn_server(&dir).await;
        for b in ["/rs-src-153", "/rs-dst-153"] {
            assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
        }
        let policy = log_policy("rs-dst-153", "logs/", "rs-src-153", "root");
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/rs-dst-153?policy", policy.as_bytes()).send().await.unwrap().status(), StatusCode::NO_CONTENT);
        let (s, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/rs-src-153?logging", status_xml("rs-dst-153", "logs/").as_bytes())).await;
        assert_eq!(s, StatusCode::OK, "{}", body);
        srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
    }
    {
        let (h, srv) = spawn_server(&dir).await;
        let (_, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/rs-src-153?logging", b"")).await;
        assert!(body.contains("<TargetBucket>rs-dst-153</TargetBucket>") && body.contains("<TargetPrefix>logs/</TargetPrefix>"), "{}", body);
        let (s, _) = status(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/rs-src-153?logging", OFF.as_bytes())).await;
        assert_eq!(s, StatusCode::OK);
        srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
    }
    {
        let (h, _srv) = spawn_server(&dir).await;
        let (_, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/rs-src-153?logging", b"")).await;
        assert!(!body.contains("LoggingEnabled"), "{}", body);
    }
    // Deleting the source bucket drops the setting with it.
    let (h, _srv) = spawn_server(&dir).await;
    let policy = log_policy("rs-dst-153", "logs/", "rs-src-153", "root");
    let _ = policy;
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::DELETE, &h, "/rs-src-153", b"").send().await.unwrap().status(), StatusCode::NO_CONTENT);
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/rs-src-153", b"").send().await.unwrap().status(), StatusCode::OK);
    let (_, body) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/rs-src-153?logging", b"")).await;
    assert!(!body.contains("LoggingEnabled"), "a recreated bucket starts without logging: {}", body);
}

fn extract_list_keys(xml: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Key>") {
        let after = &rest[start + 5..];
        let Some(end) = after.find("</Key>") else { break };
        keys.push(after[..end].to_string());
        rest = &after[end + 6..];
    }
    keys
}

/// #802: configured TargetBucket + TargetPrefix receives formatted S3 server access log objects
/// after requests + flush, and the delivered objects survive a restart.
#[tokio::test]
async fn delivered_access_logs_appear_in_target_bucket_and_survive_restart() {
    let dir = temp_dir("delivery_restart");
    let c = reqwest::Client::new();
    let log_key: String;
    let first_body: String;
    {
        let (h, state, srv) = spawn_server_with_state(&dir).await;
        for b in ["/dlv-src-802", "/dlv-dst-802"] {
            assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
        }
        let policy = log_policy("dlv-dst-802", "logs/", "dlv-src-802", "root");
        assert_eq!(
            signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/dlv-dst-802?policy", policy.as_bytes()).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/dlv-src-802?logging", status_xml("dlv-dst-802", "logs/").as_bytes())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Perform PUT, GET, HEAD, and a denied anonymous GET on the logged source bucket.
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/dlv-src-802/hello.txt", b"hello-802").send().await.unwrap().status(), StatusCode::OK);
        let resp = signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/dlv-src-802/hello.txt", b"").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "hello-802");
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::HEAD, &h, "/dlv-src-802/hello.txt", b"").send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(c.get(format!("http://{}/dlv-src-802/hello.txt", h)).send().await.unwrap().status(), StatusCode::FORBIDDEN);

        let delivered = state.flush_bucket_logs().await;
        assert!(delivered >= 1, "expected at least one delivered log object, got {}", delivered);

        let (s, list_xml) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/dlv-dst-802?list-type=2&prefix=logs%2F", b"")).await;
        assert_eq!(s, StatusCode::OK, "{}", list_xml);
        let keys = extract_list_keys(&list_xml);
        assert_eq!(keys.len(), 1, "expected 1 log object under logs/, got {:?}\n{}", keys, list_xml);
        log_key = keys[0].clone();
        assert!(log_key.starts_with("logs/"), "unexpected log key: {}", log_key);
        // Key suffix format: YYYY-MM-DD-HH-MM-SS-<UNIQUE>
        let suffix = &log_key["logs/".len()..];
        assert!(suffix.len() > 20 && suffix.as_bytes()[4] == b'-' && suffix.as_bytes()[7] == b'-' && suffix.as_bytes()[19] == b'-', "unexpected key format: {}", log_key);

        let get_resp = signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, &format!("/dlv-dst-802/{}", log_key), b"").send().await.unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        assert_eq!(get_resp.headers().get("content-type").and_then(|v| v.to_str().ok()), Some("text/plain"));
        first_body = get_resp.text().await.unwrap();
        let lines: Vec<&str> = first_body.lines().collect();
        assert!(lines.len() >= 4, "expected at least 4 log lines (PUT, GET, HEAD, denied GET), got {}:\n{}", lines.len(), first_body);
        assert!(lines.iter().any(|l| l.contains(" dlv-src-802 ") && l.contains(" REST.PUT.OBJECT hello.txt ") && l.contains(" 200 ")), "missing PUT line:\n{}", first_body);
        assert!(lines.iter().any(|l| l.contains(" dlv-src-802 ") && l.contains(" REST.GET.OBJECT hello.txt ") && l.contains(" 200 ")), "missing GET line:\n{}", first_body);
        assert!(lines.iter().any(|l| l.contains(" dlv-src-802 ") && l.contains(" REST.HEAD.OBJECT hello.txt ") && l.contains(" 200 ")), "missing HEAD line:\n{}", first_body);
        assert!(lines.iter().any(|l| l.contains(" dlv-src-802 ") && l.contains(" REST.GET.OBJECT hello.txt ") && l.contains(" 403 AccessDenied ")), "missing 403 line:\n{}", first_body);

        srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
    }

    // Restart and verify delivered log object persists and reads back identically.
    {
        let (h, _state, srv) = spawn_server_with_state(&dir).await;
        let (s, list_xml) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/dlv-dst-802?list-type=2&prefix=logs%2F", b"")).await;
        assert_eq!(s, StatusCode::OK);
        let keys = extract_list_keys(&list_xml);
        assert_eq!(keys, vec![log_key.clone()]);
        let (s, body_after) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, &format!("/dlv-dst-802/{}", log_key), b"")).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(body_after, first_body);
        srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
    }
}

/// #802: unconfigured buckets emit no log objects and keep `--access-log` and structured JSON
/// request logs completely unaffected.
#[tokio::test]
async fn unconfigured_bucket_emits_no_log_objects_and_access_log_is_unaffected() {
    let dir = temp_dir("unconfigured");
    let (h, state, srv) = spawn_server_with_state(&dir).await;
    let c = reqwest::Client::new();

    let audit_lines = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let json_lines = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    {
        let a = Arc::clone(&audit_lines);
        *state.audit_log.write() = Some(Arc::new(move |l: &str| a.lock().unwrap().push(l.to_string())));
        let j = Arc::clone(&json_lines);
        *state.access_log.write() = Some(Arc::new(move |l: &str| j.lock().unwrap().push(l.to_string())));
    }

    for b in ["/unconf-src-802", "/unconf-dst-802"] {
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
    }
    audit_lines.lock().unwrap().clear();
    json_lines.lock().unwrap().clear();

    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/unconf-src-802/item.txt", b"payload").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/unconf-src-802/item.txt", b"").send().await.unwrap().status(), StatusCode::OK);

    assert_eq!(state.flush_bucket_logs().await, 0);

    let (s, list_xml) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/unconf-dst-802?list-type=2", b"")).await;
    assert_eq!(s, StatusCode::OK);
    assert!(extract_list_keys(&list_xml).is_empty(), "expected no log objects: {}", list_xml);

    let got_audit = audit_lines.lock().unwrap().clone();
    let got_json = json_lines.lock().unwrap().clone();
    assert!(got_audit.len() >= 2, "expected --access-log lines to remain unaffected: {:?}", got_audit);
    assert!(got_audit.iter().any(|l| l.contains(" unconf-src-802 ") && l.contains(" REST.PUT.OBJECT item.txt ")));
    assert!(got_audit.iter().any(|l| l.contains(" unconf-src-802 ") && l.contains(" REST.GET.OBJECT item.txt ")));
    assert!(got_json.len() >= 2, "expected structured JSON request logs to remain unaffected: {:?}", got_json);
    assert!(got_json.iter().any(|l| l.contains("\"bucket\":\"unconf-src-802\"") && l.contains("\"key\":\"item.txt\"")));

    srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
}

/// #802: self-logging (TargetBucket == source_bucket) delivers logs without infinite recursion.
#[tokio::test]
async fn self_logging_does_not_recurse_infinitely() {
    let dir = temp_dir("self_log");
    let (h, state, srv) = spawn_server_with_state(&dir).await;
    let c = reqwest::Client::new();

    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/self-log-802", b"").send().await.unwrap().status(), StatusCode::OK);
    let policy = log_policy("self-log-802", "self-logs/", "self-log-802", "root");
    assert_eq!(
        signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/self-log-802?policy", policy.as_bytes()).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/self-log-802?logging", status_xml("self-log-802", "self-logs/").as_bytes())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/self-log-802/data.txt", b"abc").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(state.flush_bucket_logs().await, 1);
    // Subsequent flushes with no new HTTP requests must deliver 0 objects (no recursive logging).
    assert_eq!(state.flush_bucket_logs().await, 0);
    assert_eq!(state.flush_bucket_logs().await, 0);

    let (s, list_xml) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/self-log-802?list-type=2&prefix=self-logs%2F", b"")).await;
    assert_eq!(s, StatusCode::OK);
    let keys = extract_list_keys(&list_xml);
    assert_eq!(keys.len(), 1, "expected exactly 1 self-log object, got {:?}", keys);

    srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
}

/// #802: clearing logging via `<BucketLoggingStatus/>` stops further log delivery.
#[tokio::test]
async fn disabling_logging_stops_delivery() {
    let dir = temp_dir("disable_stop");
    let (h, state, srv) = spawn_server_with_state(&dir).await;
    let c = reqwest::Client::new();

    for b in ["/stop-src-802", "/stop-dst-802"] {
        assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, b, b"").send().await.unwrap().status(), StatusCode::OK);
    }
    let policy = log_policy("stop-dst-802", "logs/", "stop-src-802", "root");
    assert_eq!(
        signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/stop-dst-802?policy", policy.as_bytes()).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/stop-src-802?logging", status_xml("stop-dst-802", "logs/").as_bytes())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/stop-src-802/before.txt", b"1").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(state.flush_bucket_logs().await, 1);

    // Disable logging.
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/stop-src-802?logging", OFF.as_bytes()).send().await.unwrap().status(), StatusCode::OK);
    // Drain any log line emitted by the PutBucketLogging request itself (if any).
    let _ = state.flush_bucket_logs().await;
    let (s, list_before) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/stop-dst-802?list-type=2&prefix=logs%2F", b"")).await;
    assert_eq!(s, StatusCode::OK, "{}", list_before);
    let count_before = extract_list_keys(&list_before).len();
    assert_eq!(count_before, 1, "expected 1 log object before disabling, got {}", count_before);

    // New requests after disabling must not deliver any log objects.
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::PUT, &h, "/stop-src-802/after.txt", b"2").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/stop-src-802/after.txt", b"").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(state.flush_bucket_logs().await, 0);

    let (s, list_after) = status(signed(&c, AK_ROOT, SK_ROOT, Method::GET, &h, "/stop-dst-802?list-type=2&prefix=logs%2F", b"")).await;
    assert_eq!(s, StatusCode::OK, "{}", list_after);
    assert_eq!(extract_list_keys(&list_after).len(), count_before);

    srv.shutdown_gracefully(std::time::Duration::from_secs(10)).await;
}
