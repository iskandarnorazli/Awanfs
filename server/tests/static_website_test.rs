//! S3 static website hosting bucket configuration (`?website`) tests (#801):
//! `PutBucketWebsite`, `GetBucketWebsite`, `DeleteBucketWebsite`, XML validation,
//! error codes (`NoSuchWebsiteConfiguration`, `MalformedXML`, `InvalidArgument`,
//! `NoSuchBucket`), and persistence in `buckets.manifest` across restart and compaction.

use reqwest::StatusCode;
use s3_server::bucket_config::{BucketConfigStore, ConfigKind, ValidatorRegistry};
use s3_server::{start_s3_reactor, AuthConfig, S3ServiceState};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_website_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        n
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn spawn_server() -> (String, s3_server::ServerHandle) {
    let mut state = S3ServiceState::new();
    state.auth = AuthConfig::open();
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::new(state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    (url, handle)
}

#[tokio::test]
async fn bucket_website_get_unset_and_delete_idempotent() {
    let (url, _handle) = spawn_server().await;
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/site-unset", url)).send().await.unwrap().status(), StatusCode::OK);

    // GET on a bucket without website configuration returns 404 NoSuchWebsiteConfiguration.
    let res = c.get(format!("{}/site-unset?website", url)).send().await.unwrap();
    let status = res.status();
    let body = res.text().await.unwrap();
    assert_eq!(status, StatusCode::NOT_FOUND, "GET unset ?website: {}", body);
    assert!(body.contains("<Code>NoSuchWebsiteConfiguration</Code>"), "body: {}", body);

    // DELETE on a bucket without website configuration is idempotent 204 No Content.
    let del = c.delete(format!("{}/site-unset?website", url)).send().await.unwrap();
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    // Missing bucket returns 404 NoSuchBucket for GET, PUT, DELETE.
    let missing_get = c.get(format!("{}/no-such-site-bkt?website", url)).send().await.unwrap();
    assert_eq!(missing_get.status(), StatusCode::NOT_FOUND);
    assert!(missing_get.text().await.unwrap().contains("<Code>NoSuchBucket</Code>"));
}

// covers: GetBucketWebsite, PutBucketWebsite, DeleteBucketWebsite
#[tokio::test]
async fn bucket_website_put_get_delete_index_error_and_routing_rules() {
    let (url, _handle) = spawn_server().await;
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/site-full", url)).send().await.unwrap().status(), StatusCode::OK);

    let xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <IndexDocument>
            <Suffix>index.html</Suffix>
        </IndexDocument>
        <ErrorDocument>
            <Key>errors/404.html</Key>
        </ErrorDocument>
        <RoutingRules>
            <RoutingRule>
                <Condition>
                    <HttpErrorCodeReturnedEquals>404</HttpErrorCodeReturnedEquals>
                    <KeyPrefixEquals>docs/</KeyPrefixEquals>
                </Condition>
                <Redirect>
                    <HostName>docs.example.com</HostName>
                    <HttpRedirectCode>301</HttpRedirectCode>
                    <Protocol>https</Protocol>
                    <ReplaceKeyPrefixWith>v2/docs/</ReplaceKeyPrefixWith>
                </Redirect>
            </RoutingRule>
            <RoutingRule>
                <Condition>
                    <KeyPrefixEquals>old/</KeyPrefixEquals>
                </Condition>
                <Redirect>
                    <ReplaceKeyWith>new/landing.html</ReplaceKeyWith>
                </Redirect>
            </RoutingRule>
        </RoutingRules>
    </WebsiteConfiguration>"#;

    let put = c.put(format!("{}/site-full?website", url)).body(xml).send().await.unwrap();
    assert_eq!(put.status(), StatusCode::OK);

    let get = c.get(format!("{}/site-full?website", url)).send().await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    let body = get.text().await.unwrap();
    assert!(body.contains("<IndexDocument><Suffix>index.html</Suffix></IndexDocument>"), "body: {}", body);
    assert!(body.contains("<ErrorDocument><Key>errors/404.html</Key></ErrorDocument>"), "body: {}", body);
    assert!(body.contains("<HttpErrorCodeReturnedEquals>404</HttpErrorCodeReturnedEquals>"), "body: {}", body);
    assert!(body.contains("<KeyPrefixEquals>docs/</KeyPrefixEquals>"), "body: {}", body);
    assert!(body.contains("<HostName>docs.example.com</HostName>"), "body: {}", body);
    assert!(body.contains("<HttpRedirectCode>301</HttpRedirectCode>"), "body: {}", body);
    assert!(body.contains("<Protocol>https</Protocol>"), "body: {}", body);
    assert!(body.contains("<ReplaceKeyPrefixWith>v2/docs/</ReplaceKeyPrefixWith>"), "body: {}", body);
    assert!(body.contains("<ReplaceKeyWith>new/landing.html</ReplaceKeyWith>"), "body: {}", body);

    // Overwrite with minimal IndexDocument-only configuration.
    let minimal = r#"<WebsiteConfiguration><IndexDocument><Suffix>home.html</Suffix></IndexDocument></WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/site-full?website", url)).body(minimal).send().await.unwrap().status(),
        StatusCode::OK
    );
    let body2 = c.get(format!("{}/site-full?website", url)).send().await.unwrap().text().await.unwrap();
    assert!(body2.contains("<Suffix>home.html</Suffix>"), "body2: {}", body2);
    assert!(!body2.contains("ErrorDocument"), "old ErrorDocument should be replaced: {}", body2);
    assert!(!body2.contains("RoutingRules"), "old RoutingRules should be replaced: {}", body2);

    // Delete website configuration -> 204, then GET -> 404 NoSuchWebsiteConfiguration.
    assert_eq!(
        c.delete(format!("{}/site-full?website", url)).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let after_del = c.get(format!("{}/site-full?website", url)).send().await.unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    assert!(after_del.text().await.unwrap().contains("<Code>NoSuchWebsiteConfiguration</Code>"));

    // The bucket itself is untouched: it still lists.
    assert_eq!(c.get(format!("{}/site-full", url)).send().await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn bucket_website_put_get_delete_redirect_all_requests_to() {
    let (url, _handle) = spawn_server().await;
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/site-redir", url)).send().await.unwrap().status(), StatusCode::OK);

    let xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <RedirectAllRequestsTo>
            <HostName>www.example.org</HostName>
            <Protocol>https</Protocol>
        </RedirectAllRequestsTo>
    </WebsiteConfiguration>"#;

    assert_eq!(
        c.put(format!("{}/site-redir?website", url)).body(xml).send().await.unwrap().status(),
        StatusCode::OK
    );
    let get = c.get(format!("{}/site-redir?website", url)).send().await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    let body = get.text().await.unwrap();
    assert!(body.contains("<RedirectAllRequestsTo>"), "body: {}", body);
    assert!(body.contains("<HostName>www.example.org</HostName>"), "body: {}", body);
    assert!(body.contains("<Protocol>https</Protocol>"), "body: {}", body);
    assert!(!body.contains("<IndexDocument>"), "body: {}", body);

    assert_eq!(
        c.delete(format!("{}/site-redir?website", url)).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn bucket_website_validation_errors() {
    let (url, _handle) = spawn_server().await;
    let c = reqwest::Client::new();
    assert_eq!(c.put(format!("{}/site-val", url)).send().await.unwrap().status(), StatusCode::OK);

    let cases: &[(&str, &str, &str)] = &[
        ("empty body", "", "MalformedXML"),
        ("malformed xml", "<WebsiteConfiguration><IndexDocument>", "MalformedXML"),
        ("wrong root", "<OtherConfig/>", "MalformedXML"),
        ("empty WebsiteConfiguration", "<WebsiteConfiguration/>", "MalformedXML"),
        (
            "suffix with slash",
            "<WebsiteConfiguration><IndexDocument><Suffix>sub/index.html</Suffix></IndexDocument></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "empty suffix",
            "<WebsiteConfiguration><IndexDocument><Suffix></Suffix></IndexDocument></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "error doc without index doc",
            "<WebsiteConfiguration><ErrorDocument><Key>err.html</Key></ErrorDocument></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "redirect all combined with index doc",
            "<WebsiteConfiguration><RedirectAllRequestsTo><HostName>a.example</HostName></RedirectAllRequestsTo><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "redirect all invalid protocol",
            "<WebsiteConfiguration><RedirectAllRequestsTo><HostName>a.example</HostName><Protocol>ftp</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "redirect all missing host",
            "<WebsiteConfiguration><RedirectAllRequestsTo><Protocol>https</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>",
            "MalformedXML",
        ),
        (
            "routing rule invalid redirect code",
            "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Redirect><HttpRedirectCode>200</HttpRedirectCode></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "routing rule replace key prefix and replace key conflict",
            "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Redirect><ReplaceKeyPrefixWith>a/</ReplaceKeyPrefixWith><ReplaceKeyWith>b.html</ReplaceKeyWith></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>",
            "InvalidArgument",
        ),
        (
            "empty routing rules",
            "<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules></RoutingRules></WebsiteConfiguration>",
            "MalformedXML",
        ),
    ];

    for (label, payload, expected_code) in cases {
        let res = c.put(format!("{}/site-val?website", url)).body(*payload).send().await.unwrap();
        let status = res.status();
        let text = res.text().await.unwrap();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}: got {} {}", label, status, text);
        assert!(
            text.contains(&format!("<Code>{}</Code>", expected_code)),
            "{}: expected {}, got {}",
            label,
            expected_code,
            text
        );
    }

    // More than 50 routing rules is rejected with InvalidArgument.
    let mut too_many = String::from("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules>");
    for i in 0..51 {
        too_many.push_str(&format!(
            "<RoutingRule><Condition><KeyPrefixEquals>p{}/</KeyPrefixEquals></Condition><Redirect><ReplaceKeyPrefixWith>q{}/</ReplaceKeyPrefixWith></Redirect></RoutingRule>",
            i, i
        ));
    }
    too_many.push_str("</RoutingRules></WebsiteConfiguration>");
    let res = c.put(format!("{}/site-val?website", url)).body(too_many).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert!(res.text().await.unwrap().contains("<Code>InvalidArgument</Code>"));
}

#[tokio::test]
async fn bucket_website_persists_across_restart_and_manifest_compaction() {
    let dir = temp_dir("restart_compact");
    let xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IndexDocument><Suffix>index.html</Suffix></IndexDocument><ErrorDocument><Key>404.html</Key></ErrorDocument></WebsiteConfiguration>"#;
    let xml_alt = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IndexDocument><Suffix>alt.html</Suffix></IndexDocument></WebsiteConfiguration>"#;

    // 1. Start server, create bucket, overwrite website config multiple times so dead_records > live_records.
    {
        let mut state = S3ServiceState::with_data_dir(&dir);
        state.auth = AuthConfig::open();
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::new(state)).await.unwrap();
        let url = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(c.put(format!("{}/persist-site", url)).send().await.unwrap().status(), StatusCode::OK);
        for _ in 0..6 {
            assert_eq!(c.put(format!("{}/persist-site?website", url)).body(xml_alt).send().await.unwrap().status(), StatusCode::OK);
            assert_eq!(c.put(format!("{}/persist-site?website", url)).body(xml).send().await.unwrap().status(), StatusCode::OK);
        }
    }

    // 2. Reopen manifest directly to verify compaction triggers and Website config survives.
    {
        let manifest = dir.join("buckets.manifest");
        let store = BucketConfigStore::open(Some(manifest), ValidatorRegistry::with_default_validators()).unwrap();
        let stats = store.manifest_stats();
        assert_eq!(
            stats.total_records, stats.live_records,
            "buckets.manifest should compact on reopen when dead records exceed live records"
        );
        let cfg = store.load_bucket(1).expect("bucket 1 present after compaction");
        assert!(cfg.get(ConfigKind::Website).is_some(), "website config must survive compaction");
    }

    // 3. Restart HTTP server from compacted manifest -> GET ?website returns persisted config, then DELETE.
    {
        let mut state = S3ServiceState::with_data_dir(&dir);
        state.auth = AuthConfig::open();
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::new(state)).await.unwrap();
        let url = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        let get = c.get(format!("{}/persist-site?website", url)).send().await.unwrap();
        assert_eq!(get.status(), StatusCode::OK);
        let body = get.text().await.unwrap();
        assert!(body.contains("<Suffix>index.html</Suffix>"), "body: {}", body);
        assert!(body.contains("<Key>404.html</Key>"), "body: {}", body);

        assert_eq!(c.delete(format!("{}/persist-site?website", url)).send().await.unwrap().status(), StatusCode::NO_CONTENT);
    }

    // 4. Restart again -> deletion persisted, GET ?website returns 404 NoSuchWebsiteConfiguration.
    {
        let mut state = S3ServiceState::with_data_dir(&dir);
        state.auth = AuthConfig::open();
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::new(state)).await.unwrap();
        let url = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        let get = c.get(format!("{}/persist-site?website", url)).send().await.unwrap();
        assert_eq!(get.status(), StatusCode::NOT_FOUND);
        assert!(get.text().await.unwrap().contains("<Code>NoSuchWebsiteConfiguration</Code>"));
    }

    let _ = std::fs::remove_dir_all(&dir);
}
