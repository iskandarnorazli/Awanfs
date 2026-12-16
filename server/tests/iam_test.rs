//! #53: several access keys, each with a policy. Gate: an admin, a read-only user and a
//! bucket-scoped user; out-of-scope requests are 403 AccessDenied; a wrong secret is 403
//! SignatureDoesNotMatch; the file reloads.

use reqwest::{Method, StatusCode};
use s3_server::iam::{glob_match, Iam, ReloadingIam};
use s3_server::request_log::clf_time;
use s3_server::{compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState, SigV4KeyCache};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn amz_date(secs: u64) -> String {
    let t = clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20])
}

/// A SigV4-signed request (header form), signed in the test with the library's primitives.
#[allow(clippy::too_many_arguments)]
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
    let canonical_query = q.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join("&");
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
    let canonical_headers: String = hdrs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_names: String = hdrs.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>().join(";");
    let canonical = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.as_str(), path, canonical_query, canonical_headers, signed_names, hash
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", date, scope, sha256_hex(canonical.as_bytes()));
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), sk, &date[..8], "us-east-1", "s3", &sts);
    let mut req = c
        .request(method, format!("http://{}{}", host, path_and_query))
        .header("x-amz-date", date)
        .header("x-amz-content-sha256", hash);
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    req.header(
        "authorization",
        format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={},Signature={}", ak, scope, signed_names, sig),
    )
    .body(body.to_vec())
}

fn signed(c: &reqwest::Client, ak: &str, sk: &str, method: Method, host: &str, path_and_query: &str, body: &[u8]) -> reqwest::RequestBuilder {
    signed_headers(c, ak, sk, method, host, path_and_query, &[], body)
}

const CONFIG: &str = r#"
[[users]]
name = "admin"
account = "team"
id = "team-admin-id"
display_name = "Team Admin"
email = "admin@team.example"
access_key = "AKADMIN"
secret_key = "admin-secret"
policy = '{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}'

[[users]]
name = "reader"
account = "team"
access_key = "AKREADER"
secret_key = "reader-secret"
policy = '''{"Statement": [{"Effect": "Allow", "Action": ["s3:GetObject", "s3:ListBucket", "s3:ListAllMyBuckets"], "Resource": "*"}]}'''

[[users]]
name = "scoped"
account = "team"
access_key = "AKSCOPED"
secret_key = "scoped-secret"
policy = '''{"Statement": [
  {"Effect": "Allow", "Action": "s3:*", "Resource": ["arn:aws:s3:::team-a", "arn:aws:s3:::team-a/*"]},
  {"Effect": "Deny", "Action": "s3:DeleteObject", "Resource": "arn:aws:s3:::team-a/keep/*"}
]}'''
"#;

fn write_config(dir: &Path, text: &str) -> PathBuf {
    let p = dir.join("awanfs.toml");
    std::fs::write(&p, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    p
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_iam_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn admin_reader_and_scoped_users_get_what_their_policies_say() {
    let dir = temp_dir("gate");
    let iam = ReloadingIam::open(&write_config(&dir, CONFIG)).unwrap();
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig { credentials: None, allow_anonymous: false };
    *st.iam.write() = Some(Arc::clone(&iam));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    let admin = |m: Method, p: &str, b: &[u8]| signed(&c, "AKADMIN", "admin-secret", m, &host, p, b);
    let reader = |m: Method, p: &str, b: &[u8]| signed(&c, "AKREADER", "reader-secret", m, &host, p, b);
    let scoped = |m: Method, p: &str, b: &[u8]| signed(&c, "AKSCOPED", "scoped-secret", m, &host, p, b);

    for b in ["/team-a", "/team-b"] {
        assert_eq!(admin(Method::PUT, b, b"").send().await.unwrap().status(), StatusCode::OK, "admin creates {}", b);
    }
    assert_eq!(admin(Method::PUT, "/team-b/doc", b"b-data").send().await.unwrap().status(), StatusCode::OK);

    // Read-only: reads work, writes and deletes are AccessDenied.
    assert_eq!(reader(Method::GET, "/team-b/doc", b"").send().await.unwrap().text().await.unwrap(), "b-data");
    for (m, p) in [(Method::PUT, "/team-b/new"), (Method::DELETE, "/team-b/doc"), (Method::PUT, "/team-c")] {
        let res = reader(m.clone(), p, b"x").send().await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "reader {} {}", m, p);
        assert!(res.text().await.unwrap().contains("AccessDenied"));
    }
    assert_eq!(admin(Method::GET, "/team-b/doc", b"").send().await.unwrap().status(), StatusCode::OK, "reader's DELETE did nothing");

    // Bucket-scoped: everything in team-a, nothing elsewhere, and its Deny wins.
    assert_eq!(scoped(Method::PUT, "/team-a/x", b"a-data").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(scoped(Method::GET, "/team-a/x", b"").send().await.unwrap().text().await.unwrap(), "a-data");
    assert_eq!(scoped(Method::GET, "/team-b/doc", b"").send().await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(scoped(Method::PUT, "/team-b/y", b"y").send().await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(scoped(Method::PUT, "/team-a/keep/z", b"z").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(scoped(Method::DELETE, "/team-a/keep/z", b"").send().await.unwrap().status(), StatusCode::FORBIDDEN, "explicit Deny");
    // CopyObject needs GetObject on the source too.
    let res = signed_headers(&c, "AKSCOPED", "scoped-secret", Method::PUT, &host, "/team-a/copy", &[("x-amz-copy-source", "/team-b/doc")], b"").send().await.unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN, "copying from a bucket it cannot read");
    // DeleteObjects is checked per key.
    let body = b"<Delete><Object><Key>x</Key></Object><Object><Key>keep/z</Key></Object></Delete>";
    let xml = scoped(Method::POST, "/team-a?delete", body).send().await.unwrap().text().await.unwrap();
    assert!(xml.contains("<Deleted><Key>x</Key>") || xml.contains("<Key>x</Key>"), "{}", xml);
    assert!(xml.contains("AccessDenied"), "keep/z is refused inside the batch: {}", xml);
    assert_eq!(scoped(Method::GET, "/team-a/x", b"").send().await.unwrap().status(), StatusCode::NOT_FOUND, "the batch deleted x");
    assert_eq!(scoped(Method::GET, "/team-a/keep/z", b"").send().await.unwrap().status(), StatusCode::OK, "the refused key is still there");

    // Admin can do everything.
    assert_eq!(admin(Method::DELETE, "/team-b/doc", b"").send().await.unwrap().status(), StatusCode::NO_CONTENT);

    // Wrong secret, unknown key.
    let res = signed(&c, "AKREADER", "not-the-secret", Method::GET, &host, "/team-a/x", b"").send().await.unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert!(res.text().await.unwrap().contains("SignatureDoesNotMatch"));
    let res = signed(&c, "AKNOBODY", "x", Method::GET, &host, "/team-a/x", b"").send().await.unwrap();
    assert!(res.text().await.unwrap().contains("InvalidAccessKeyId"));

    // Reload: the reader is removed; a broken file keeps the current users.
    let without_reader = CONFIG.split("[[users]]").filter(|u| !u.contains("AKREADER")).collect::<Vec<_>>().join("[[users]]");
    write_config(&dir, &without_reader);
    iam.reload().unwrap();
    let res = reader(Method::GET, "/team-a/keep/z", b"").send().await.unwrap();
    assert!(res.text().await.unwrap().contains("InvalidAccessKeyId"), "the reader is gone after the reload");
    write_config(&dir, "this is not toml [[[");
    let reload_err = iam.reload().expect_err("invalid TOML must fail reload");
    assert!(!reload_err.is_empty(), "reload error must explain failure");
    assert_eq!(scoped(Method::GET, "/team-a/keep/z", b"").send().await.unwrap().status(), StatusCode::OK, "users kept after a failed reload");
}

#[test]
fn unsupported_policy_parts_are_refused_instead_of_ignored() {
    for bad in [
        r#"{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*", "Condition": {"IpAddress": {}}}}"#,
        r#"{"Statement": {"Effect": "Allow", "NotAction": "s3:DeleteObject", "Resource": "*"}}"#,
        r#"{"Statement": {"Effect": "Maybe", "Action": "s3:*", "Resource": "*"}}"#,
        r#"not json"#,
    ] {
        let cfg = format!("[[users]]\nname = \"u\"\naccess_key = \"AK\"\nsecret_key = \"s\"\npolicy = '{}'\n", bad);
        let err = Iam::parse(&cfg).expect_err(&format!("accepted: {}", bad));
        assert!(!err.is_empty());
    }
    let dup = "[[users]]\nname=\"a\"\naccess_key=\"AK\"\nsecret_key=\"s\"\npolicy='{\"Statement\":[]}'\n[[users]]\nname=\"b\"\naccess_key=\"AK\"\nsecret_key=\"t\"\npolicy='{\"Statement\":[]}'\n";
    let dup_err = Iam::parse(dup).expect_err("one access key twice");
    assert!(dup_err.contains("used twice"), "{}", dup_err);
}

#[test]
fn glob_matching() {
    assert!(glob_match("s3:*", "s3:GetObject"));
    assert!(glob_match("s3:Get*", "s3:GetObject"));
    assert!(!glob_match("s3:Get*", "s3:PutObject"));
    assert!(glob_match("arn:aws:s3:::b/*", "arn:aws:s3:::b/a/c"));
    assert!(!glob_match("arn:aws:s3:::b/*", "arn:aws:s3:::b"));
    assert!(glob_match("arn:aws:s3:::b?", "arn:aws:s3:::b1"));
    assert!(glob_match("*", ""));
    assert!(glob_match("*", "*"));
    assert!(glob_match("*", "*abc"));
    assert!(glob_match("arn:aws:s3:::b/*", "arn:aws:s3:::b/*secret"));
    assert!(glob_match("a*b", "a*xb"));
    assert!(!glob_match("a*b", "a"));
}

#[test]
fn action_matching_is_case_insensitive_while_resources_stay_exact() {
    let cfg = r#"
[[users]]
name = "mixed"
account = "team"
access_key = "AKMIX"
secret_key = "mix-secret"
policy = '''{"Statement": [
  {"Effect": "Allow", "Action": ["s3:GetBucketCors", "s3:get*", "s3:putobject"], "Resource": "arn:aws:s3:::Team-Bkt/*"},
  {"Effect": "Allow", "Action": "s3:deleteobject", "Resource": "arn:aws:s3:::Team-Bkt/*"}
]}'''
"#;
    let iam = Iam::parse(cfg).unwrap();
    assert!(iam.allows("AKMIX", "s3:GetBucketCORS", "arn:aws:s3:::Team-Bkt/obj"));
    assert!(iam.allows("AKMIX", "s3:GetObject", "arn:aws:s3:::Team-Bkt/obj"));
    assert!(iam.allows("AKMIX", "s3:PutObject", "arn:aws:s3:::Team-Bkt/obj"));
    assert_eq!(
        iam.evaluate_user("mixed", "s3:GetBucketCORS", "arn:aws:s3:::Team-Bkt/obj"),
        s3_server::authz::PolicyMatch::Allow
    );
    assert_eq!(
        iam.may_delete_in_bucket("mixed", "Team-Bkt"),
        s3_server::authz::PolicyMatch::Allow
    );
    // Resource ARNs remain case-sensitive per AWS IAM spec.
    assert!(!iam.allows("AKMIX", "s3:GetObject", "arn:aws:s3:::team-bkt/obj"));
}

#[cfg(unix)]
#[test]
fn a_config_readable_by_others_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("perm");
    let p = write_config(&dir, CONFIG);
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
    let err = Iam::load(&p).expect_err("refused");
    assert!(err.contains("chmod 600"), "{}", err);
}

/// A config user's large chunked upload is streamed (#36) and its chunk signatures are checked
/// with that user's secret: one byte changed after signing is refused and nothing is stored.
#[tokio::test]
async fn a_config_users_streamed_chunked_upload_is_checked_with_its_own_secret() {
    let dir = temp_dir("chunked");
    let iam = ReloadingIam::open(&write_config(&dir, CONFIG)).unwrap();
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig { credentials: None, allow_anonymous: false };
    *st.iam.write() = Some(iam);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    assert_eq!(signed(&c, "AKSCOPED", "scoped-secret", Method::PUT, &host, "/team-a", b"").send().await.unwrap().status(), StatusCode::OK);
    let chunks: Vec<Vec<u8>> = (0..3).map(|i| vec![b'a' + i as u8; 2 << 20]).collect();
    for (key, tamper, want) in [("good", false, StatusCode::OK), ("bad", true, StatusCode::FORBIDDEN)] {
        let res = chunked(&c, "AKSCOPED", "scoped-secret", &host, &format!("/team-a/{}", key), &chunks, tamper).send().await.unwrap();
        assert_eq!(res.status(), want, "{}: {}", key, res.text().await.unwrap());
    }
    let res = signed(&c, "AKSCOPED", "scoped-secret", Method::GET, &host, "/team-a/bad", b"").send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND, "the tampered upload stored nothing");
    let res = signed(&c, "AKSCOPED", "scoped-secret", Method::GET, &host, "/team-a/good", b"").send().await.unwrap();
    assert_eq!(res.bytes().await.unwrap().len(), 6 << 20);
}

/// A signed aws-chunked PUT (STREAMING-AWS4-HMAC-SHA256-PAYLOAD); `tamper` flips a byte of
/// chunk 0 after signing.
fn chunked(c: &reqwest::Client, ak: &str, sk: &str, host: &str, path: &str, chunks: &[Vec<u8>], tamper: bool) -> reqwest::RequestBuilder {
    let date = amz_date(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let decoded: usize = chunks.iter().map(|c| c.len()).sum();
    let canonical = format!(
        "PUT\n{}\n\nhost:{}\nx-amz-content-sha256:STREAMING-AWS4-HMAC-SHA256-PAYLOAD\nx-amz-date:{}\nx-amz-decoded-content-length:{}\n\nhost;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length\nSTREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        path, host, date, decoded
    );
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let cache = SigV4KeyCache::new();
    let sign = |sts: &str| compute_sigv4_signature(&cache, sk, &date[..8], "us-east-1", "s3", sts);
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
        .header("authorization", format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length,Signature={}", ak, scope, seed))
        .body(body)
}

#[test]
fn users_file_fields_defaults_and_validation() {
    let cfg = r#"
[[users]]
name = "alice"
access_key = "AKALICE"
secret_key = "alice-secret"
policy = '{"Statement": []}'

[[users]]
name = "bob"
account = "shared-acct"
id = "bob-canonical-id"
display_name = "Bob Builder"
email = "bob@example.com"
access_key = "AKBOB"
secret_key = "bob-secret"
policy = '{"Statement": []}'
"#;
    let iam = Iam::parse(cfg).unwrap();
    let alice = iam.user("AKALICE").unwrap();
    assert_eq!(alice.name, "alice");
    assert_eq!(alice.account, "alice");
    assert_eq!(alice.display_name, "alice");
    assert_eq!(alice.email, None);
    assert!(!alice.id.is_empty());
    // Default id is a stable hash of the user name.
    let iam2 = Iam::parse(cfg).unwrap();
    assert_eq!(alice.id, iam2.user("AKALICE").unwrap().id);
    assert_ne!(alice.id, "alice");

    let bob = iam.user("AKBOB").unwrap();
    assert_eq!(bob.name, "bob");
    assert_eq!(bob.account, "shared-acct");
    assert_eq!(bob.id, "bob-canonical-id");
    assert_eq!(bob.display_name, "Bob Builder");
    assert_eq!(bob.email.as_deref(), Some("bob@example.com"));

    // Duplicate user names are rejected.
    let dup_name = r#"
[[users]]
name = "dup"
access_key = "AK1"
secret_key = "s1"
policy = '{"Statement": []}'
[[users]]
name = "dup"
access_key = "AK2"
secret_key = "s2"
policy = '{"Statement": []}'
"#;
    let dup_name_err = Iam::parse(dup_name).expect_err("duplicate user names must be rejected");
    assert!(dup_name_err.to_lowercase().contains("duplicate") || dup_name_err.contains("dup"), "{}", dup_name_err);

    // Empty name, id, or account is rejected.
    for bad_field in [r#"name = """#, r#"name = "x"
id = """#, r#"name = "x"
account = """#] {
        let bad = format!("[[users]]\n{}\naccess_key = \"AK\"\nsecret_key = \"s\"\npolicy = '{{\"Statement\":[]}}'\n", bad_field);
        let empty_err = Iam::parse(&bad).expect_err(&format!("accepted: {}", bad_field));
        assert!(!empty_err.is_empty());
    }

    // Colons and line breaks in name, account, or id are rejected (buckets.manifest safety).
    for bad_char in [":", "\n", "\r"] {
        for field in ["name", "account", "id"] {
            let mut toml_fields = "name = \"safe\"\n".to_string();
            if field == "name" {
                toml_fields = format!("name = {:?}\n", format!("a{}b", bad_char));
            } else {
                toml_fields.push_str(&format!("{} = {:?}\n", field, format!("a{}b", bad_char)));
            }
            let bad = format!("[[users]]\n{}access_key = \"AK\"\nsecret_key = \"s\"\npolicy = '{{\"Statement\":[]}}'\n", toml_fields);
            let char_err = Iam::parse(&bad).expect_err(&format!("accepted forbidden {:?} in {}", bad_char, field));
            assert!(!char_err.is_empty());
        }
    }
}

#[tokio::test]
async fn same_account_users_share_ownership_and_removing_user_preserves_ownership() {
    let dir = temp_dir("shared_acct");
    let cfg_v1 = r#"
[[users]]
name = "alice"
account = "team-shared"
access_key = "AKALICE"
secret_key = "alice-secret"
policy = '{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}'

[[users]]
name = "bob"
account = "team-shared"
access_key = "AKBOB"
secret_key = "bob-secret"
policy = '{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}'
"#;
    let iam = ReloadingIam::open(&write_config(&dir, cfg_v1)).unwrap();
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig { credentials: None, allow_anonymous: false };
    *st.iam.write() = Some(Arc::clone(&iam));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();

    assert_eq!(signed(&c, "AKALICE", "alice-secret", Method::PUT, &host, "/shared-bkt", b"").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(signed(&c, "AKALICE", "alice-secret", Method::PUT, &host, "/shared-bkt/doc", b"team-bytes").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(signed(&c, "AKBOB", "bob-secret", Method::GET, &host, "/shared-bkt/doc", b"").send().await.unwrap().text().await.unwrap(), "team-bytes");
    assert_eq!(signed(&c, "AKBOB", "bob-secret", Method::PUT, &host, "/shared-bkt/doc2", b"bob-bytes").send().await.unwrap().status(), StatusCode::OK);

    // Remove alice from config and reload; bob still owns and can read/delete team-shared's bucket and objects.
    let cfg_v2 = r#"
[[users]]
name = "bob"
account = "team-shared"
access_key = "AKBOB"
secret_key = "bob-secret"
policy = '{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}'
"#;
    write_config(&dir, cfg_v2);
    iam.reload().unwrap();
    assert_eq!(signed(&c, "AKALICE", "alice-secret", Method::GET, &host, "/shared-bkt/doc", b"").send().await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(signed(&c, "AKBOB", "bob-secret", Method::GET, &host, "/shared-bkt/doc", b"").send().await.unwrap().text().await.unwrap(), "team-bytes");
    assert_eq!(signed(&c, "AKBOB", "bob-secret", Method::DELETE, &host, "/shared-bkt/doc", b"").send().await.unwrap().status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn cross_account_isolation_blocks_other_account_even_with_wildcard_policy() {
    let dir = temp_dir("cross_acct");
    let cfg = r#"
[[users]]
name = "alice"
id = "alice-id"
display_name = "Alice"
email = "alice@example.com"
access_key = "AKALICE"
secret_key = "alice-secret"
policy = '{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}'

[[users]]
name = "bob"
id = "bob-id"
display_name = "Bob"
email = "bob@example.com"
access_key = "AKBOB"
secret_key = "bob-secret"
policy = '{"Statement": {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}}'
"#;
    let iam = ReloadingIam::open(&write_config(&dir, cfg)).unwrap();
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig { credentials: Some(("AKROOT".into(), "root-secret".into())), allow_anonymous: false };
    *st.iam.write() = Some(iam);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(st)).await.unwrap();
    let host = handle.local_addr.to_string();
    let c = reqwest::Client::new();
    let alice = |m: Method, p: &str, b: &[u8]| signed(&c, "AKALICE", "alice-secret", m, &host, p, b);
    let bob = |m: Method, p: &str, b: &[u8]| signed(&c, "AKBOB", "bob-secret", m, &host, p, b);
    let root = |m: Method, p: &str, b: &[u8]| signed(&c, "AKROOT", "root-secret", m, &host, p, b);

    assert_eq!(alice(Method::PUT, "/alice-bkt", b"").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(alice(Method::PUT, "/alice-bkt/secret", b"top-secret").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(bob(Method::PUT, "/bob-bkt", b"").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(root(Method::PUT, "/root-bkt", b"").send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(root(Method::PUT, "/root-bkt/item", b"root-data").send().await.unwrap().status(), StatusCode::OK);

    // Bob cannot access Alice's or Root's buckets/objects despite s3:* on * in his identity policy.
    for (m, p) in [
        (Method::GET, "/alice-bkt/secret"),
        (Method::HEAD, "/alice-bkt/secret"),
        (Method::PUT, "/alice-bkt/hijack"),
        (Method::DELETE, "/alice-bkt/secret"),
        (Method::GET, "/alice-bkt"),
        (Method::GET, "/alice-bkt?list-type=2"),
        (Method::HEAD, "/alice-bkt"),
        (Method::DELETE, "/alice-bkt"),
        (Method::GET, "/root-bkt/item"),
        (Method::PUT, "/root-bkt/hijack"),
        (Method::DELETE, "/root-bkt/item"),
    ] {
        let res = bob(m.clone(), p, b"x").send().await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "bob {} {}", m, p);
    }
    // Root cannot access Alice's bucket without a bucket policy or ACL either.
    assert_eq!(root(Method::GET, "/alice-bkt/secret", b"").send().await.unwrap().status(), StatusCode::FORBIDDEN);
    // Batch delete on Alice's bucket is denied for Bob.
    let del_xml = b"<Delete><Object><Key>secret</Key></Object></Delete>";
    assert_eq!(bob(Method::POST, "/alice-bkt?delete", del_xml).send().await.unwrap().status(), StatusCode::FORBIDDEN);
    // CopyObject from Alice's bucket into Bob's bucket is denied for Bob.
    let copy_res = signed_headers(&c, "AKBOB", "bob-secret-0000000000000000000000", Method::PUT, &host, "/bob-bkt/stolen", &[("x-amz-copy-source", "/alice-bkt/secret")], b"").send().await.unwrap();
    assert_eq!(copy_res.status(), StatusCode::FORBIDDEN);
    // CreateBucket on an already-existing bucket owned by another account returns 409 BucketAlreadyExists.
    let conflict = bob(Method::PUT, "/alice-bkt", b"").send().await.unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert!(conflict.text().await.unwrap().contains("BucketAlreadyExists"));
    // ListBuckets only returns the caller's own buckets.
    let bob_list = bob(Method::GET, "/", b"").send().await.unwrap().text().await.unwrap();
    assert!(bob_list.contains("bob-bkt") && !bob_list.contains("alice-bkt") && !bob_list.contains("root-bkt"), "{}", bob_list);
    let alice_list = alice(Method::GET, "/", b"").send().await.unwrap().text().await.unwrap();
    assert!(alice_list.contains("alice-bkt") && !alice_list.contains("bob-bkt") && !alice_list.contains("root-bkt"), "{}", alice_list);
}
