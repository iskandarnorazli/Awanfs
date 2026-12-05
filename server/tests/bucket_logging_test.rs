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

async fn spawn_server(dir: &Path) -> (String, s3_server::ServerHandle) {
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
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    (handle.local_addr.to_string(), handle)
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
