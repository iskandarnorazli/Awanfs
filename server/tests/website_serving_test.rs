//! #904: Dedicated opt-in `--website-listen` (`AWANFS_WEBSITE_LISTEN`) static website
//! endpoint serving backed by persisted `?website` configuration (#801, Owner Decision Option A).

use reqwest::redirect::Policy as RedirectPolicy;
use reqwest::StatusCode;
use s3_server::reactor::{start_s3_reactor_with_config, ListenerRole, ReactorConfig};
use s3_server::request_log::clf_time;
use s3_server::website::{build_redirect_all_location, validate_redirect_location, RedirectAllRequestsTo, WebsiteProtocol};
use s3_server::{
    compute_sigv4_signature, sha256_hex, AuthConfig, S3ServiceState, ServerHandle, SigV4KeyCache,
};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const AK_ROOT: &str = "AKWEB904ROOT00000000";
const STRONG_SECRET: &str = "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo";
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn amz_date(secs: u64) -> String {
    let t = clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20])
}

fn signed_root(
    c: &reqwest::Client,
    method: reqwest::Method,
    s3_url: &str,
    path_and_query: &str,
    body: &[u8],
) -> reqwest::RequestBuilder {
    let host = s3_url.trim_start_matches("http://");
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
    let canonical_headers = format!("host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n", host, hash, date);
    let signed_names = "host;x-amz-content-sha256;x-amz-date";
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
    let sig = compute_sigv4_signature(&SigV4KeyCache::new(), STRONG_SECRET, &date[..8], "us-east-1", "s3", &sts);
    c.request(method, format!("{}{}", s3_url, path_and_query))
        .header("x-amz-date", date)
        .header("x-amz-content-sha256", hash)
        .header(
            "authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={},Signature={}",
                AK_ROOT, scope, signed_names, sig
            ),
        )
        .body(body.to_vec())
}

fn tmp_path(name: &str) -> PathBuf {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("awanfs_web904_{}_{}_{}", std::process::id(), n, name))
}

fn tls_fixture(name: &str) -> String {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls").join(name);
    if name.contains("key") {
        let dst = tmp_path(name);
        std::fs::copy(&src, &dst).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        return dst.to_str().unwrap().to_string();
    }
    src.to_str().unwrap().to_string()
}

fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(RedirectPolicy::none())
        .build()
        .unwrap()
}

async fn spawn_s3_and_website() -> (String, ServerHandle, String, SocketAddr, ServerHandle) {
    let mut state = S3ServiceState::new();
    state.auth = AuthConfig {
        credentials: Some((AK_ROOT.to_string(), STRONG_SECRET.to_string())),
        allow_anonymous: true,
    };
    let state = Arc::new(state);
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let s3 = start_s3_reactor_with_config(
        any,
        Arc::clone(&state),
        ReactorConfig {
            role: ListenerRole::S3Only,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let web = start_s3_reactor_with_config(
        any,
        state,
        ReactorConfig {
            role: ListenerRole::WebsiteOnly,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let web_addr = web.local_addr;
    (
        format!("http://{}", s3.local_addr),
        s3,
        format!("http://{}", web_addr),
        web_addr,
        web,
    )
}

async fn put_public_read_policy(c: &reqwest::Client, s3: &str, bucket: &str) {
    let policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Sid":"PublicRead","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{}/*"}}]}}"#,
        bucket
    );
    let res = c.put(format!("{}/{}?policy", s3, bucket)).body(policy).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT, "put public policy failed");
}

async fn raw_http_request(addr: SocketAddr, raw: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let _ = stream.set_nodelay(true);
    stream.write_all(raw.as_bytes()).await.unwrap();
    let _ = stream.flush().await;
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut buf))
        .await
        .expect("raw HTTP response timeout");
    String::from_utf8_lossy(&buf).into_owned()
}

#[tokio::test]
async fn website_index_and_subdirectory_resolution() {
    let (s3, _s3_h, web, web_addr, _web_h) = spawn_s3_and_website().await;
    let c = no_redirect_client();

    assert_eq!(c.put(format!("{}/site-index", s3)).send().await.unwrap().status(), StatusCode::OK);
    put_public_read_policy(&c, &s3, "site-index").await;

    let website_xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <IndexDocument><Suffix>index.html</Suffix></IndexDocument>
    </WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-index?website", s3)).body(website_xml).send().await.unwrap().status(),
        StatusCode::OK
    );

    // Upload root index, subdirectory index, direct object, and JS asset with headers.
    assert_eq!(
        c.put(format!("{}/site-index/index.html", s3))
            .header("content-type", "text/html; charset=utf-8")
            .header("cache-control", "public, max-age=300")
            .body("<h1>Home</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-index/sub/index.html", s3))
            .header("content-type", "text/html")
            .body("<h1>Sub</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-index/about", s3))
            .header("content-type", "text/plain")
            .body("about-body")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-index/assets/app.js", s3))
            .header("content-type", "application/javascript")
            .header("cache-control", "public, max-age=3600")
            .body("0123456789abcdefghij")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1. Virtual-host routing: `<bucket>.s3-website.<host>`, `<bucket>.s3-website-<region>.<host>`, `<bucket>.localhost`
    for host in [
        format!("site-index.s3-website.us-east-1.example.com:{}", web_addr.port()),
        format!("site-index.s3-website-us-east-1.example.com:{}", web_addr.port()),
        format!("site-index.localhost:{}", web_addr.port()),
    ] {
        let res = c.get(format!("{}/", web)).header("host", &host).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "vhost root {}", host);
        assert_eq!(res.headers().get("content-type").unwrap(), "text/html; charset=utf-8");
        assert_eq!(res.headers().get("cache-control").unwrap(), "public, max-age=300");
        assert!(res.headers().get("etag").is_some(), "ETag missing");
        assert_eq!(res.text().await.unwrap(), "<h1>Home</h1>");
    }

    // 2. Path-style routing: `/<bucket>/` serves index, `/<bucket>` redirects to `/<bucket>/`.
    let ps_root = c.get(format!("{}/site-index/", web)).send().await.unwrap();
    assert_eq!(ps_root.status(), StatusCode::OK);
    assert_eq!(ps_root.text().await.unwrap(), "<h1>Home</h1>");

    let ps_noslash = c.get(format!("{}/site-index", web)).send().await.unwrap();
    assert_eq!(ps_noslash.status(), StatusCode::FOUND);
    assert_eq!(ps_noslash.headers().get("location").unwrap(), "/site-index/");

    // 3. Subdirectory `/sub/` serves `sub/index.html`, `/sub` redirects to `/sub/` (vhost & path-style).
    let vh_sub = c
        .get(format!("{}/sub/", web))
        .header("host", format!("site-index.localhost:{}", web_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(vh_sub.status(), StatusCode::OK);
    assert_eq!(vh_sub.text().await.unwrap(), "<h1>Sub</h1>");

    let vh_sub_redir = c
        .get(format!("{}/sub", web))
        .header("host", format!("site-index.localhost:{}", web_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(vh_sub_redir.status(), StatusCode::FOUND);
    assert_eq!(vh_sub_redir.headers().get("location").unwrap(), "/sub/");

    let ps_sub = c.get(format!("{}/site-index/sub/", web)).send().await.unwrap();
    assert_eq!(ps_sub.status(), StatusCode::OK);
    assert_eq!(ps_sub.text().await.unwrap(), "<h1>Sub</h1>");

    let ps_sub_redir = c.get(format!("{}/site-index/sub", web)).send().await.unwrap();
    assert_eq!(ps_sub_redir.status(), StatusCode::FOUND);
    assert_eq!(ps_sub_redir.headers().get("location").unwrap(), "/site-index/sub/");

    // 4. Direct object without trailing slash is served directly (not redirected).
    let direct = c.get(format!("{}/site-index/about", web)).send().await.unwrap();
    assert_eq!(direct.status(), StatusCode::OK);
    assert_eq!(direct.text().await.unwrap(), "about-body");

    // 5. Virtual-host takes strict precedence over path-style: `/site-index/about` on vhost looks up key `site-index/about` -> 404.
    let vhost_prec = c
        .get(format!("{}/site-index/about", web))
        .header("host", format!("site-index.localhost:{}", web_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(vhost_prec.status(), StatusCode::NOT_FOUND);

    // 5b. HTTP/2 (`h2c`) sends `:authority` with no HTTP/1.1 `Host` header; vhost routing must resolve via `:authority`.
    let h2c = reqwest::Client::builder()
        .http2_prior_knowledge()
        .redirect(RedirectPolicy::none())
        .resolve("site-index.s3-website.example.com", web_addr)
        .build()
        .unwrap();
    let h2_res = h2c
        .get(format!("http://site-index.s3-website.example.com:{}/", web_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(h2_res.version(), reqwest::Version::HTTP_2);
    assert_eq!(h2_res.status(), StatusCode::OK);
    assert_eq!(h2_res.text().await.unwrap(), "<h1>Home</h1>");

    // 6. HEAD returns metadata headers with empty body.
    let head = c
        .head(format!("{}/site-index/assets/app.js", web))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers().get("content-type").unwrap(), "application/javascript");
    assert_eq!(head.headers().get("cache-control").unwrap(), "public, max-age=3600");
    assert_eq!(head.headers().get("content-length").unwrap(), "20");
    assert!(head.headers().get("etag").is_some());
    assert!(head.bytes().await.unwrap().is_empty());

    // 7. Range GET (206) and out-of-bounds Range (416).
    let partial = c
        .get(format!("{}/site-index/assets/app.js", web))
        .header("range", "bytes=0-4")
        .send()
        .await
        .unwrap();
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(partial.headers().get("content-range").unwrap(), "bytes 0-4/20");
    assert_eq!(partial.text().await.unwrap(), "01234");

    let bad_range = c
        .get(format!("{}/site-index/assets/app.js", web))
        .header("range", "bytes=999-1000")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);
}

#[tokio::test]
async fn website_custom_error_document_and_routing_rules() {
    let (s3, _s3_h, web, web_addr, _web_h) = spawn_s3_and_website().await;
    let c = no_redirect_client();

    assert_eq!(c.put(format!("{}/site-rules", s3)).send().await.unwrap().status(), StatusCode::OK);
    // Allow public read on everything except `secret/*`.
    let policy = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Sid": "PublicRead", "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::site-rules/*"},
            {"Sid": "DenySecret", "Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::site-rules/secret/*"}
        ]
    }"#;
    assert_eq!(
        c.put(format!("{}/site-rules?policy", s3)).body(policy).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );

    let website_xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <IndexDocument><Suffix>index.html</Suffix></IndexDocument>
        <ErrorDocument><Key>errors/404.html</Key></ErrorDocument>
        <RoutingRules>
            <RoutingRule>
                <Condition>
                    <KeyPrefixEquals>legacy/</KeyPrefixEquals>
                </Condition>
                <Redirect>
                    <ReplaceKeyPrefixWith>modern/</ReplaceKeyPrefixWith>
                    <HttpRedirectCode>301</HttpRedirectCode>
                </Redirect>
            </RoutingRule>
            <RoutingRule>
                <Condition>
                    <HttpErrorCodeReturnedEquals>404</HttpErrorCodeReturnedEquals>
                    <KeyPrefixEquals>docs/</KeyPrefixEquals>
                </Condition>
                <Redirect>
                    <HostName>docs.example.com</HostName>
                    <Protocol>https</Protocol>
                    <ReplaceKeyPrefixWith>v2/</ReplaceKeyPrefixWith>
                    <HttpRedirectCode>307</HttpRedirectCode>
                </Redirect>
            </RoutingRule>
            <RoutingRule>
                <Condition>
                    <HttpErrorCodeReturnedEquals>404</HttpErrorCodeReturnedEquals>
                    <KeyPrefixEquals>moved/</KeyPrefixEquals>
                </Condition>
                <Redirect>
                    <ReplaceKeyWith>gone.html</ReplaceKeyWith>
                    <HttpRedirectCode>301</HttpRedirectCode>
                </Redirect>
            </RoutingRule>
        </RoutingRules>
    </WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-rules?website", s3)).body(website_xml).send().await.unwrap().status(),
        StatusCode::OK
    );

    assert_eq!(
        c.put(format!("{}/site-rules/index.html", s3))
            .header("content-type", "text/html")
            .body("<h1>Index</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-rules/errors/404.html", s3))
            .header("content-type", "text/html; charset=utf-8")
            .body("<h1>Custom Error Page</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-rules/docs/existing.html", s3))
            .header("content-type", "text/html")
            .body("<p>Existing doc</p>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-rules/secret/private.txt", s3))
            .header("content-type", "text/plain")
            .body("TOP-SECRET-DATA")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1. Custom ErrorDocument rendered on 404 preserving 404 status.
    let err404 = c.get(format!("{}/site-rules/missing.html", web)).send().await.unwrap();
    assert_eq!(err404.status(), StatusCode::NOT_FOUND);
    assert_eq!(err404.headers().get("content-type").unwrap(), "text/html; charset=utf-8");
    assert_eq!(err404.text().await.unwrap(), "<h1>Custom Error Page</h1>");

    // HEAD on 404 preserves 404 status and empty body.
    let err404_head = c.head(format!("{}/site-rules/missing.html", web)).send().await.unwrap();
    assert_eq!(err404_head.status(), StatusCode::NOT_FOUND);
    assert_eq!(err404_head.headers().get("content-type").unwrap(), "text/html; charset=utf-8");
    assert!(err404_head.bytes().await.unwrap().is_empty());

    // Range header on missing page must still return 404 ErrorDocument (not 206/416).
    let err404_range = c
        .get(format!("{}/site-rules/missing.html", web))
        .header("range", "bytes=0-3")
        .send()
        .await
        .unwrap();
    assert_eq!(err404_range.status(), StatusCode::NOT_FOUND);
    assert_eq!(err404_range.text().await.unwrap(), "<h1>Custom Error Page</h1>");

    // 2. Custom ErrorDocument rendered on 403 preserving 403 status (never leaking secret object).
    let err403 = c.get(format!("{}/site-rules/secret/private.txt", web)).send().await.unwrap();
    assert_eq!(err403.status(), StatusCode::FORBIDDEN);
    let err403_body = err403.text().await.unwrap();
    assert_eq!(err403_body, "<h1>Custom Error Page</h1>");
    assert!(!err403_body.contains("TOP-SECRET-DATA"));

    // 3. Unconditional prefix routing rule (301) in both vhost and path-style.
    let vhost = format!("site-rules.localhost:{}", web_addr.port());
    let pref_vh = c
        .get(format!("{}/legacy/guide.html", web))
        .header("host", &vhost)
        .send()
        .await
        .unwrap();
    assert_eq!(pref_vh.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(
        pref_vh.headers().get("location").unwrap(),
        &format!("http://{}/modern/guide.html", vhost)
    );

    let pref_ps = c.get(format!("{}/site-rules/legacy/guide.html", web)).send().await.unwrap();
    assert_eq!(pref_ps.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(
        pref_ps.headers().get("location").unwrap(),
        &format!("http://{}/site-rules/modern/guide.html", web_addr)
    );

    // 4. Error-code 404 + prefix rule (307): existing doc serves 200; missing doc redirects 307 to https://docs.example.com/v2/...
    let ok_doc = c.get(format!("{}/site-rules/docs/existing.html", web)).send().await.unwrap();
    assert_eq!(ok_doc.status(), StatusCode::OK);
    assert_eq!(ok_doc.text().await.unwrap(), "<p>Existing doc</p>");

    let redir_307 = c
        .get(format!("{}/docs/missing.html", web))
        .header("host", &vhost)
        .send()
        .await
        .unwrap();
    assert_eq!(redir_307.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        redir_307.headers().get("location").unwrap(),
        "https://docs.example.com/v2/missing.html"
    );

    // 5. Error-code 404 + ReplaceKeyWith rule (301).
    let redir_replace = c
        .get(format!("{}/moved/old-article.html", web))
        .header("host", &vhost)
        .send()
        .await
        .unwrap();
    assert_eq!(redir_replace.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(
        redir_replace.headers().get("location").unwrap(),
        &format!("http://{}/gone.html", vhost)
    );

    // 6. Subdirectory Deny existence oracle check: `GET /site-rules/secret` (no trailing slash)
    //    must return 403 BOTH when `secret/index.html` is absent and when it exists.
    let secret_dir_absent = c.get(format!("{}/site-rules/secret", web)).send().await.unwrap();
    assert_eq!(
        secret_dir_absent.status(),
        StatusCode::FORBIDDEN,
        "denied subdir without index.html must return 403, not 404"
    );
    assert_eq!(
        c.put(format!("{}/site-rules/secret/index.html", s3))
            .header("content-type", "text/html")
            .body("SECRET-INDEX")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let secret_dir_present = c.get(format!("{}/site-rules/secret", web)).send().await.unwrap();
    assert_eq!(secret_dir_present.status(), StatusCode::FORBIDDEN);
    assert!(!secret_dir_present.text().await.unwrap().contains("SECRET-INDEX"));

    // 7. Scoped bucket policy (`public/*` only): unconditional routing rule matching `private/`
    //    must fail closed with 403 (not 301), while a rule under `public/` still redirects.
    assert_eq!(c.put(format!("{}/site-scoped", s3)).send().await.unwrap().status(), StatusCode::OK);
    let scoped_policy = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Sid": "PublicPrefixOnly", "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::site-scoped/public/*"}
        ]
    }"#;
    assert_eq!(
        c.put(format!("{}/site-scoped?policy", s3)).body(scoped_policy).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let scoped_website = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <IndexDocument><Suffix>index.html</Suffix></IndexDocument>
        <RoutingRules>
            <RoutingRule>
                <Condition><KeyPrefixEquals>private/</KeyPrefixEquals></Condition>
                <Redirect><ReplaceKeyPrefixWith>leaked/</ReplaceKeyPrefixWith><HttpRedirectCode>301</HttpRedirectCode></Redirect>
            </RoutingRule>
            <RoutingRule>
                <Condition><KeyPrefixEquals>public/old/</KeyPrefixEquals></Condition>
                <Redirect><ReplaceKeyPrefixWith>public/new/</ReplaceKeyPrefixWith><HttpRedirectCode>301</HttpRedirectCode></Redirect>
            </RoutingRule>
        </RoutingRules>
    </WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-scoped?website", s3)).body(scoped_website).send().await.unwrap().status(),
        StatusCode::OK
    );
    let private_rule_res = c.get(format!("{}/site-scoped/private/foo", web)).send().await.unwrap();
    assert_eq!(
        private_rule_res.status(),
        StatusCode::FORBIDDEN,
        "scoped bucket policy allowing only public/* must not execute routing rule on private/"
    );
    let public_rule_res = c.get(format!("{}/site-scoped/public/old/page.html", web)).send().await.unwrap();
    assert_eq!(public_rule_res.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(
        public_rule_res.headers().get("location").unwrap(),
        &format!("http://{}/site-scoped/public/new/page.html", web_addr)
    );
}

#[tokio::test]
async fn website_redirect_all_and_object_redirect() {
    let (s3, _s3_h, web, web_addr, _web_h) = spawn_s3_and_website().await;
    let c = no_redirect_client();

    // 1. RedirectAllRequestsTo
    assert_eq!(c.put(format!("{}/site-all", s3)).send().await.unwrap().status(), StatusCode::OK);
    let redir_xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <RedirectAllRequestsTo>
            <HostName>www.example.org</HostName>
            <Protocol>https</Protocol>
        </RedirectAllRequestsTo>
    </WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-all?website", s3)).body(redir_xml).send().await.unwrap().status(),
        StatusCode::OK
    );

    let r_vh = c
        .get(format!("{}/docs/page.html?tab=1", web))
        .header("host", format!("site-all.s3-website.example.com:{}", web_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(r_vh.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(r_vh.headers().get("location").unwrap(), "https://www.example.org/docs/page.html?tab=1");

    let r_ps = c.get(format!("{}/site-all/docs/page.html?tab=1", web)).send().await.unwrap();
    assert_eq!(r_ps.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(r_ps.headers().get("location").unwrap(), "https://www.example.org/docs/page.html?tab=1");

    let r_head = c.head(format!("{}/site-all/", web)).send().await.unwrap();
    assert_eq!(r_head.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(r_head.headers().get("location").unwrap(), "https://www.example.org/");
    assert!(r_head.bytes().await.unwrap().is_empty());

    // Enabling restrict_public_buckets=true denies even RedirectAllRequestsTo with 403.
    let pab_xml = r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <BlockPublicAcls>false</BlockPublicAcls>
        <IgnorePublicAcls>false</IgnorePublicAcls>
        <BlockPublicPolicy>false</BlockPublicPolicy>
        <RestrictPublicBuckets>true</RestrictPublicBuckets>
    </PublicAccessBlockConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-all?publicAccessBlock", s3)).body(pab_xml).send().await.unwrap().status(),
        StatusCode::OK
    );
    let r_blocked = c.get(format!("{}/site-all/docs/page.html", web)).send().await.unwrap();
    assert_eq!(r_blocked.status(), StatusCode::FORBIDDEN);

    // 2. Object-level `x-amz-website-redirect-location` returns 301 + Location + header on website port,
    //    while S3 API port continues returning 200 OK with body + header.
    assert_eq!(c.put(format!("{}/site-objr", s3)).send().await.unwrap().status(), StatusCode::OK);
    put_public_read_policy(&c, &s3, "site-objr").await;
    assert_eq!(
        c.put(format!("{}/site-objr?website", s3))
            .body("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-objr/old.html", s3))
            .header("x-amz-website-redirect-location", "/new.html")
            .body("redirect-placeholder")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-objr/ext.html", s3))
            .header("x-amz-website-redirect-location", "https://example.org/landing")
            .header("content-length", "0")
            .body("")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let obj_r1 = c.get(format!("{}/site-objr/old.html", web)).send().await.unwrap();
    assert_eq!(obj_r1.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(obj_r1.headers().get("location").unwrap(), "/new.html");
    assert_eq!(obj_r1.headers().get("x-amz-website-redirect-location").unwrap(), "/new.html");
    assert!(obj_r1.bytes().await.unwrap().is_empty());

    let obj_r2 = c.get(format!("{}/site-objr/ext.html", web)).send().await.unwrap();
    assert_eq!(obj_r2.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(obj_r2.headers().get("location").unwrap(), "https://example.org/landing");
    assert_eq!(obj_r2.headers().get("x-amz-website-redirect-location").unwrap(), "https://example.org/landing");

    // S3 API port still returns 200 OK with body.
    let s3_get = c.get(format!("{}/site-objr/old.html", s3)).send().await.unwrap();
    assert_eq!(s3_get.status(), StatusCode::OK);
    assert_eq!(s3_get.headers().get("x-amz-website-redirect-location").unwrap(), "/new.html");
    assert_eq!(s3_get.text().await.unwrap(), "redirect-placeholder");
}

#[tokio::test]
async fn website_access_control_and_public_access_block() {
    let (s3, _s3_h, web, _web_addr, _web_h) = spawn_s3_and_website().await;
    let c = no_redirect_client();

    // 1. Missing bucket -> 404 NoSuchBucket.
    let no_bkt = c.get(format!("{}/no-such-web-bkt/", web)).send().await.unwrap();
    assert_eq!(no_bkt.status(), StatusCode::NOT_FOUND);
    assert!(no_bkt.text().await.unwrap().contains("NoSuchBucket"));

    // 2. Bucket without ?website -> 404 NoSuchWebsiteConfiguration.
    assert_eq!(c.put(format!("{}/site-noweb", s3)).send().await.unwrap().status(), StatusCode::OK);
    put_public_read_policy(&c, &s3, "site-noweb").await;
    let no_web = c.get(format!("{}/site-noweb/", web)).send().await.unwrap();
    assert_eq!(no_web.status(), StatusCode::NOT_FOUND);
    assert!(no_web.text().await.unwrap().contains("NoSuchWebsiteConfiguration"));

    // 3. Private bucket WITH ?website -> MUST fail closed 403 even though S3 server has allow_anonymous=true!
    assert_eq!(c.put(format!("{}/site-priv", s3)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/site-priv?website", s3))
            .body("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><ErrorDocument><Key>err.html</Key></ErrorDocument></WebsiteConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-priv/index.html", s3)).body("PRIVATE-INDEX").send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-priv/sub/index.html", s3)).body("PRIVATE-SUB").send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-priv/err.html", s3)).body("PRIVATE-ERR").send().await.unwrap().status(),
        StatusCode::OK
    );
    for path in ["/site-priv/", "/site-priv/index.html", "/site-priv/sub", "/site-priv/missing.html"] {
        let res = c.get(format!("{}{}", web, path)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "private path {} must return 403", path);
        let body = res.text().await.unwrap();
        assert!(!body.contains("PRIVATE-"), "leaked private content on {}: {}", path, body);
    }

    // 4. Public bucket policy + RestrictPublicBuckets toggle.
    put_public_read_policy(&c, &s3, "site-priv").await;
    let ok_now = c.get(format!("{}/site-priv/", web)).send().await.unwrap();
    assert_eq!(ok_now.status(), StatusCode::OK);
    assert_eq!(ok_now.text().await.unwrap(), "PRIVATE-INDEX");

    let pab_restrict = r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <BlockPublicAcls>false</BlockPublicAcls>
        <IgnorePublicAcls>false</IgnorePublicAcls>
        <BlockPublicPolicy>false</BlockPublicPolicy>
        <RestrictPublicBuckets>true</RestrictPublicBuckets>
    </PublicAccessBlockConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-priv?publicAccessBlock", s3)).body(pab_restrict).send().await.unwrap().status(),
        StatusCode::OK
    );
    let blocked = c.get(format!("{}/site-priv/", web)).send().await.unwrap();
    assert_eq!(blocked.status(), StatusCode::FORBIDDEN);
    assert!(!blocked.text().await.unwrap().contains("PRIVATE-INDEX"));

    assert_eq!(
        signed_root(&c, reqwest::Method::DELETE, &s3, "/site-priv?publicAccessBlock", b"")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(c.get(format!("{}/site-priv/", web)).send().await.unwrap().status(), StatusCode::OK);

    // 5. Public object ACL (under ObjectWriter ownership) + IgnorePublicAcls / RestrictPublicBuckets enforcement.
    assert_eq!(
        c.put(format!("{}/site-acl", s3))
            .header("x-amz-object-ownership", "ObjectWriter")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-acl?website", s3))
            .body("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-acl/index.html", s3))
            .header("x-amz-acl", "public-read")
            .header("content-type", "text/html")
            .body("<h1>ACL Public</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-acl/private.txt", s3))
            .body("ACL-PRIVATE")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let acl_ok = c.get(format!("{}/site-acl/", web)).send().await.unwrap();
    assert_eq!(acl_ok.status(), StatusCode::OK);
    assert_eq!(acl_ok.text().await.unwrap(), "<h1>ACL Public</h1>");

    let acl_priv = c.get(format!("{}/site-acl/private.txt", web)).send().await.unwrap();
    assert_eq!(acl_priv.status(), StatusCode::FORBIDDEN);
    assert!(!acl_priv.text().await.unwrap().contains("ACL-PRIVATE"));

    let pab_ignore_acls = r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <BlockPublicAcls>false</BlockPublicAcls>
        <IgnorePublicAcls>true</IgnorePublicAcls>
        <BlockPublicPolicy>false</BlockPublicPolicy>
        <RestrictPublicBuckets>false</RestrictPublicBuckets>
    </PublicAccessBlockConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-acl?publicAccessBlock", s3))
            .body(pab_ignore_acls)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(c.get(format!("{}/site-acl/", web)).send().await.unwrap().status(), StatusCode::FORBIDDEN);

    assert_eq!(
        c.put(format!("{}/site-acl?publicAccessBlock", s3))
            .body(pab_restrict)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(c.get(format!("{}/site-acl/", web)).send().await.unwrap().status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn website_method_restrictions_and_api_isolation() {
    let (s3, _s3_h, web, _web_addr, _web_h) = spawn_s3_and_website().await;
    let c = no_redirect_client();

    assert_eq!(c.put(format!("{}/site-iso", s3)).send().await.unwrap().status(), StatusCode::OK);
    put_public_read_policy(&c, &s3, "site-iso").await;
    assert_eq!(
        c.put(format!("{}/site-iso?website", s3))
            .body("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-iso/index.html", s3))
            .header("content-type", "text/html")
            .body("<h1>Iso Home</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1. All mutating / non-(GET,HEAD) methods return 405 Method Not Allowed with `Allow: GET, HEAD`.
    for (method, path) in [
        (reqwest::Method::PUT, "/site-iso/pwn.txt"),
        (reqwest::Method::POST, "/site-iso/"),
        (reqwest::Method::DELETE, "/site-iso/index.html"),
        (reqwest::Method::PATCH, "/site-iso/index.html"),
        (reqwest::Method::OPTIONS, "/site-iso/index.html"),
    ] {
        let res = c
            .request(method.clone(), format!("{}{}", web, path))
            .body("attempted-mutation")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED, "{} {}", method, path);
        assert_eq!(res.headers().get("allow").unwrap(), "GET, HEAD");
    }
    // Verify nothing was mutated or deleted!
    assert_eq!(c.get(format!("{}/site-iso/pwn.txt", s3)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(c.get(format!("{}/site-iso/index.html", s3)).send().await.unwrap().text().await.unwrap(), "<h1>Iso Home</h1>");

    // 2. Admin endpoints are NEVER exposed on the website listener.
    for admin_path in ["/_awanfs/health/live", "/_awanfs/health/ready", "/_awanfs/metrics", "/_awanfs/scrub"] {
        let res = c.get(format!("{}{}", web, admin_path)).send().await.unwrap();
        assert!(
            res.status() == StatusCode::BAD_REQUEST || res.status() == StatusCode::NOT_FOUND,
            "admin path {} returned {}",
            admin_path,
            res.status()
        );
        let body = res.text().await.unwrap();
        assert!(!body.contains("awanfs_"), "leaked metrics on {}: {}", admin_path, body);
    }

    // 3. S3 subresource query parameters (`?list-type=2`, `?policy`, `?website`, `?acl`) do NOT invoke S3 APIs.
    for q in ["?list-type=2", "?policy", "?website", "?acl"] {
        let res = c.get(format!("{}/site-iso/{}", web, q)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "query {}", q);
        let body = res.text().await.unwrap();
        assert_eq!(body, "<h1>Iso Home</h1>", "query {} must serve index.html, not S3 API response", q);
    }

    // 4. `response-content-type` query override is ignored on website listener (no XSS override).
    let no_ov = c
        .get(format!("{}/site-iso/index.html?response-content-type=text/javascript", web))
        .send()
        .await
        .unwrap();
    assert_eq!(no_ov.status(), StatusCode::OK);
    assert_eq!(no_ov.headers().get("content-type").unwrap(), "text/html");

    // 5. `?versionId=` cannot expose superseded versions on the website listener.
    let ver_xml = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-iso?versioning", s3)).body(ver_xml).send().await.unwrap().status(),
        StatusCode::OK
    );
    let v1_resp = c
        .put(format!("{}/site-iso/ver.txt", s3))
        .header("content-type", "text/plain")
        .body("SUPERSEDED-SECRET-V1")
        .send()
        .await
        .unwrap();
    assert_eq!(v1_resp.status(), StatusCode::OK);
    let v1_id = v1_resp.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();
    assert_eq!(
        c.put(format!("{}/site-iso/ver.txt", s3))
            .header("content-type", "text/plain")
            .body("CURRENT-PUBLIC-V2")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let web_ver = c
        .get(format!("{}/site-iso/ver.txt?versionId={}", web, v1_id))
        .send()
        .await
        .unwrap();
    assert_eq!(web_ver.status(), StatusCode::OK);
    let web_ver_body = web_ver.text().await.unwrap();
    assert_eq!(web_ver_body, "CURRENT-PUBLIC-V2");
    assert!(!web_ver_body.contains("SUPERSEDED-SECRET-V1"));

    // 6. S3 API port does NOT serve static website HTML even with `.s3-website.` Host header.
    let s3_list = c.get(format!("{}/site-iso/", s3)).send().await.unwrap();
    assert_eq!(s3_list.status(), StatusCode::OK);
    let s3_body = s3_list.text().await.unwrap();
    assert!(s3_body.contains("<ListBucketResult"), "S3 port must serve S3 XML, got: {}", s3_body);
}

#[tokio::test]
async fn website_raw_tcp_security_negative_controls() {
    let (s3, _s3_h, _web, web_addr, _web_h) = spawn_s3_and_website().await;
    let c = no_redirect_client();

    assert_eq!(c.put(format!("{}/site-sec", s3)).send().await.unwrap().status(), StatusCode::OK);
    put_public_read_policy(&c, &s3, "site-sec").await;
    assert_eq!(c.put(format!("{}/other-bkt", s3)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/other-bkt/secret.txt", s3)).body("OTHER-BUCKET-SECRET").send().await.unwrap().status(),
        StatusCode::OK
    );

    let website_xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <IndexDocument><Suffix>index.html</Suffix></IndexDocument>
        <RoutingRules>
            <RoutingRule>
                <Condition><KeyPrefixEquals>old/</KeyPrefixEquals></Condition>
                <Redirect><ReplaceKeyPrefixWith>new/</ReplaceKeyPrefixWith><HttpRedirectCode>301</HttpRedirectCode></Redirect>
            </RoutingRule>
        </RoutingRules>
    </WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-sec?website", s3)).body(website_xml).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/site-sec/index.html", s3)).body("<h1>Safe</h1>").send().await.unwrap().status(),
        StatusCode::OK
    );

    // Raw TCP negative controls: NTFS ADS `::$DATA`, backslash `\`, `../` traversal, `//` open redirect, malformed Host, CRLF.
    let hostile_requests = [
        ("ntfs_ads_raw", format!("GET /site-sec/index.html::$DATA HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("ntfs_ads_encoded", format!("GET /site-sec/index.html%3a%3a$DATA HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("backslash_raw", format!("GET /site-sec/\\index.html HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("backslash_encoded", format!("GET /site-sec/%5cindex.html HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("dotdot_raw", format!("GET /site-sec/../other-bkt/secret.txt HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("dotdot_encoded", format!("GET /site-sec/%2e%2e/other-bkt/secret.txt HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("dotdot_nested", format!("GET /site-sec/sub/../../other-bkt/secret.txt HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("double_slash_open_redirect", format!("GET //evil.com/index.html HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("malformed_host_slash", "GET / HTTP/1.1\r\nHost: evil.com/bad\r\nConnection: close\r\n\r\n".to_string()),
        ("malformed_vhost_bucket", "GET / HTTP/1.1\r\nHost: bad_bucket.s3-website.example.com\r\nConnection: close\r\n\r\n".to_string()),
        ("duplicate_host_headers", format!("GET /site-sec/ HTTP/1.1\r\nHost: {}\r\nHost: evil.com\r\nConnection: close\r\n\r\n", web_addr)),
        ("mismatched_uri_authority_and_host", "GET http://evil.localhost/ HTTP/1.1\r\nHost: site-sec.localhost\r\nConnection: close\r\n\r\n".to_string()),
        ("crlf_in_redirect_path", format!("GET /site-sec/old/x%0d%0aX-Injected:pwn HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
        ("crlf_in_redirect_query", format!("GET /site-sec/old/x?a=1%0d%0aSet-Cookie:pwn=1 HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", web_addr)),
    ];

    for (label, raw) in &hostile_requests {
        let resp = raw_http_request(web_addr, raw).await;
        let status_line = resp.lines().next().unwrap_or("");
        assert!(
            status_line.contains(" 400 "),
            "{} expected 400 Bad Request, got: {}\nfull:\n{}",
            label,
            status_line,
            resp
        );
        assert!(!resp.contains("OTHER-BUCKET-SECRET"), "{}: leaked cross-bucket secret", label);
        assert!(!resp.contains("<h1>Safe</h1>"), "{}: served index.html for hostile path", label);
        assert!(!resp.to_ascii_lowercase().contains("\r\nx-injected:"), "{}: CRLF header injected", label);
        assert!(!resp.to_ascii_lowercase().contains("\r\nset-cookie:"), "{}: Set-Cookie header injected", label);
    }

    // Config-write CRLF and host-smuggling negative controls in PutBucketWebsite.
    let bad_configs = [
        (
            "crlf_in_redirect_all_host",
            "<WebsiteConfiguration><RedirectAllRequestsTo><HostName>evil.com&#13;&#10;Set-Cookie: a=b</HostName></RedirectAllRequestsTo></WebsiteConfiguration>",
        ),
        (
            "userinfo_in_redirect_all_host",
            "<WebsiteConfiguration><RedirectAllRequestsTo><HostName>good.com@evil.com</HostName></RedirectAllRequestsTo></WebsiteConfiguration>",
        ),
        (
            "crlf_in_routing_rule_host",
            "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Redirect><HostName>evil.com&#10;X-Bad: 1</HostName></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>",
        ),
        (
            "crlf_in_replace_key_with",
            "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Redirect><ReplaceKeyWith>a&#13;&#10;X-Bad: 1</ReplaceKeyWith></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>",
        ),
        (
            "protocol_relative_replace_key",
            "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Redirect><ReplaceKeyWith>//evil.com/pwn</ReplaceKeyWith></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>",
        ),
    ];
    for (label, xml) in bad_configs {
        let res = c.put(format!("{}/site-sec?website", s3)).body(xml).send().await.unwrap();
        let status = res.status();
        let body = res.text().await.unwrap();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}: expected 400, got {} {}", label, status, body);
        assert!(body.contains("<Code>InvalidArgument</Code>"), "{}: expected InvalidArgument, got {}", label, body);
    }

    // Pure redirect validation negative controls (defense-in-depth even on corrupted in-memory config).
    let err_crlf = validate_redirect_location("https://example.com/a\r\nX-Injected: 1").unwrap_err();
    assert!(err_crlf.contains("control"), "unexpected error: {}", err_crlf);
    let err_proto_rel = validate_redirect_location("//evil.com/phish").unwrap_err();
    assert!(err_proto_rel.contains("protocol-relative"), "unexpected error: {}", err_proto_rel);
    let err_js = validate_redirect_location("javascript:alert(1)").unwrap_err();
    assert!(err_js.contains("scheme"), "unexpected error: {}", err_js);
    let bad_ra = RedirectAllRequestsTo {
        host_name: "evil.com\r\nX-Bad: 1".to_string(),
        protocol: Some(WebsiteProtocol::Https),
    };
    let err_ra = build_redirect_all_location(&bad_ra, "http", "/", None).unwrap_err();
    assert!(err_ra.contains("HostName") || err_ra.contains("control"), "unexpected error: {}", err_ra);
}

fn spawn_binary_with_stderr(extra: &[&str], env: &[(&str, &str)], stderr_file: Option<&Path>) -> std::process::Child {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    for (k, _) in std::env::vars() {
        if k.starts_with("AWANFS_") || k.starts_with("S3_") || k.starts_with("AWAN_S3_") {
            cmd.env_remove(k);
        }
    }
    cmd.args(["--port", &port.to_string(), "--allow-anonymous"])
        .args(extra)
        .env("AWANFS_LOG", "off");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let stderr_cfg = match stderr_file {
        Some(p) => Stdio::from(std::fs::File::create(p).unwrap()),
        None => Stdio::piped(),
    };
    cmd.stdout(Stdio::piped()).stderr(stderr_cfg).spawn().unwrap()
}

fn read_line_starting(out: &mut BufReader<std::process::ChildStdout>, prefix: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut line = String::new();
    while Instant::now() < deadline {
        line.clear();
        if out.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        if line.starts_with(prefix) {
            return line;
        }
    }
    panic!("never saw stdout line starting with {:?}", prefix);
}

#[tokio::test]
async fn website_listen_binary_cli_env_and_production_profile() {
    // 1. CLI `--website-listen 127.0.0.1:0` binds and serves a public website bucket.
    let err1 = tmp_path("cli_stderr.log");
    let mut child = spawn_binary_with_stderr(&["--website-listen", "127.0.0.1:0"], &[], Some(&err1));
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let s3_line = read_line_starting(&mut stdout, "S3 Storage Server listening on http://");
    let s3_addr = s3_line
        .trim_start_matches("S3 Storage Server listening on http://")
        .split_whitespace()
        .next()
        .unwrap()
        .to_string();
    let web_line = read_line_starting(&mut stdout, "Website endpoints on http://");
    let web_addr = web_line.trim_start_matches("Website endpoints on http://").trim().to_string();
    let web_port: u16 = web_addr.rsplit_once(':').unwrap().1.parse().unwrap();
    assert_ne!(web_port, 0, "bound website port must not be 0: {}", web_line);

    let c = no_redirect_client();
    let s3_url = format!("http://{}", s3_addr);
    let web_url = format!("http://{}", web_addr);
    assert_eq!(c.put(format!("{}/cli-site", s3_url)).send().await.unwrap().status(), StatusCode::OK);
    put_public_read_policy(&c, &s3_url, "cli-site").await;
    assert_eq!(
        c.put(format!("{}/cli-site?website", s3_url))
            .body("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/cli-site/index.html", s3_url))
            .header("content-type", "text/html")
            .body("<h1>CLI Website Works</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let resp = c.get(format!("{}/cli-site/", web_url)).send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.text().await.unwrap(), "<h1>CLI Website Works</h1>");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_file(&err1);

    // 2. Env `AWANFS_WEBSITE_LISTEN=127.0.0.1:0` starts website listener.
    let err2 = tmp_path("env_stderr.log");
    let mut child_env = spawn_binary_with_stderr(&[], &[("AWANFS_WEBSITE_LISTEN", "127.0.0.1:0")], Some(&err2));
    let mut stdout_env = BufReader::new(child_env.stdout.take().unwrap());
    let web_line_env = read_line_starting(&mut stdout_env, "Website endpoints on http://");
    let env_port: u16 = web_line_env
        .trim_start_matches("Website endpoints on http://")
        .trim()
        .rsplit_once(':')
        .unwrap()
        .1
        .parse()
        .unwrap();
    assert_ne!(env_port, 0);
    let _ = child_env.kill();
    let _ = child_env.wait();
    let _ = std::fs::remove_file(&err2);

    // 3. Invalid `--website-listen` stops binary with exit code 2.
    for bad in ["not-an-address", "127.0.0.1", "127.0.0.1:99999"] {
        let out = spawn_binary_with_stderr(&["--website-listen", bad], &[], None)
            .wait_with_output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{}: {}", bad, String::from_utf8_lossy(&out.stderr));
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("--website-listen"),
            "{}: stderr={}",
            bad,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // 4. `--profile production`: disabled by default (no warning); allowed with clear warning when explicitly set.
    let data_dir = tmp_path("prod_data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let (cert, key) = (tls_fixture("cert.pem"), tls_fixture("key.pem"));

    let run_check = |extra: &[&str]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_awanfs"));
        for (k, _) in std::env::vars() {
            if k.starts_with("AWANFS_") || k.starts_with("S3_") || k.starts_with("AWAN_S3_") {
                cmd.env_remove(k);
            }
        }
        cmd.args([
            "check-config",
            "--profile",
            "production",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--cert",
            &cert,
            "--key",
            &key,
        ])
        .args(extra)
        .env("AWANFS_ACCESS_KEY", "AKPRODTEST0000000000")
        .env("AWANFS_SECRET_KEY", STRONG_SECRET)
        .output()
        .unwrap()
    };

    let prod_default = run_check(&[]);
    let prod_default_out = String::from_utf8_lossy(&prod_default.stdout);
    assert_eq!(prod_default.status.code(), Some(0), "prod default: {}", prod_default_out);
    assert!(
        !prod_default_out.contains("website-listen"),
        "website-listen must be disabled by default in production: {}",
        prod_default_out
    );

    let prod_with_web = run_check(&["--website-listen", "127.0.0.1:8080"]);
    let prod_with_web_out = String::from_utf8_lossy(&prod_with_web.stdout);
    assert_eq!(prod_with_web.status.code(), Some(0), "prod explicit website-listen: {}", prod_with_web_out);
    assert!(
        prod_with_web_out.contains("warning: website-listen:"),
        "expected production warning for explicit --website-listen: {}",
        prod_with_web_out
    );

    let _ = std::fs::remove_dir_all(&data_dir);
}
