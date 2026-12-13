//! Regression tests for Issue #806: conditional CopyObject destination preconditions
//! (`If-None-Match: *` on absent vs existing keys in unversioned and versioned buckets,
//! and S3 weak-ETag `W/` comparison rules on `If-Match` / `If-None-Match`).

use reqwest::header::{ETAG, IF_MATCH, IF_NONE_MATCH, LAST_MODIFIED};
use reqwest::StatusCode;
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_condcopy_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Server {
    dir: PathBuf,
    url: String,
    client: reqwest::Client,
    handle: Option<s3_server::ServerHandle>,
}

impl Server {
    async fn start(name: &str) -> Self {
        let dir = temp_dir(name);
        let state = Arc::new(S3ServiceState::with_data_dir(&dir));
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&state)).await.expect("start reactor");
        Server {
            dir,
            url: format!("http://{}", handle.local_addr),
            client: reqwest::Client::new(),
            handle: Some(handle),
        }
    }

    async fn create_bucket(&self, bucket: &str) {
        let res = self.client.put(format!("{}/{}", self.url, bucket)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    async fn enable_versioning(&self, bucket: &str) {
        let res = self
            .client
            .put(format!("{}/{}?versioning", self.url, bucket))
            .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(h) = self.handle.take() {
            h.shutdown();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn copy_object_if_none_match_star_unversioned_and_versioned() {
    let s = Server::start("if_none_match_star").await;

    for (bucket, versioned) in [("unver-copy-bkt", false), ("ver-copy-bkt", true)] {
        s.create_bucket(bucket).await;
        if versioned {
            s.enable_versioning(bucket).await;
        }

        let src_url = format!("{}/{}/src.bin", s.url, bucket);
        let fresh_dst_url = format!("{}/{}/fresh-dst.bin", s.url, bucket);
        let existing_dst_url = format!("{}/{}/existing-dst.bin", s.url, bucket);
        let copy_source = format!("/{}/src.bin", bucket);

        let src_put = s.client.put(&src_url).body("copied-source-payload").send().await.unwrap();
        assert_eq!(src_put.status(), StatusCode::OK);
        let src_etag = src_put.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

        // 1. CopyObject onto a non-existent destination key with If-None-Match: * -> 200 OK
        let copy_fresh = s
            .client
            .put(&fresh_dst_url)
            .header("x-amz-copy-source", &copy_source)
            .header(IF_NONE_MATCH, "*")
            .send()
            .await
            .unwrap();
        assert_eq!(
            copy_fresh.status(),
            StatusCode::OK,
            "bucket={bucket}: CopyObject onto absent key with If-None-Match: * should succeed"
        );
        let get_fresh = s.client.get(&fresh_dst_url).send().await.unwrap();
        assert_eq!(get_fresh.status(), StatusCode::OK);
        assert_eq!(
            get_fresh.headers().get(ETAG).and_then(|v| v.to_str().ok()),
            Some(src_etag.as_str())
        );
        assert_eq!(get_fresh.bytes().await.unwrap().as_ref(), b"copied-source-payload");

        // 2. CopyObject onto an existing destination key with If-None-Match: * -> 412 PreconditionFailed,
        //    leaving existing payload, ETag, and (when versioned) current VersionId untouched.
        let orig_put = s
            .client
            .put(&existing_dst_url)
            .body("original-destination-payload")
            .send()
            .await
            .unwrap();
        assert_eq!(orig_put.status(), StatusCode::OK);
        let orig_etag = orig_put.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        let orig_vid = orig_put
            .headers()
            .get("x-amz-version-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        assert_ne!(orig_etag, src_etag);

        let copy_blocked = s
            .client
            .put(&existing_dst_url)
            .header("x-amz-copy-source", &copy_source)
            .header(IF_NONE_MATCH, "*")
            .send()
            .await
            .unwrap();
        assert_eq!(
            copy_blocked.status(),
            StatusCode::PRECONDITION_FAILED,
            "bucket={bucket}: CopyObject onto existing key with If-None-Match: * must return 412"
        );
        assert_eq!(
            copy_blocked.headers().get(ETAG).and_then(|v| v.to_str().ok()),
            Some(orig_etag.as_str())
        );
        assert!(copy_blocked.headers().get(LAST_MODIFIED).is_some());
        let err_xml = copy_blocked.text().await.unwrap();
        assert!(
            err_xml.contains("<Code>PreconditionFailed</Code>"),
            "bucket={bucket}: expected PreconditionFailed XML, got: {err_xml}"
        );

        let get_after = s.client.get(&existing_dst_url).send().await.unwrap();
        assert_eq!(get_after.status(), StatusCode::OK);
        assert_eq!(
            get_after.headers().get(ETAG).and_then(|v| v.to_str().ok()),
            Some(orig_etag.as_str()),
            "bucket={bucket}: destination ETag must remain untouched after 412"
        );
        if versioned {
            let after_vid = get_after
                .headers()
                .get("x-amz-version-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            assert_eq!(
                after_vid, orig_vid,
                "bucket={bucket}: destination VersionId must remain untouched after 412"
            );
        }
        assert_eq!(
            get_after.bytes().await.unwrap().as_ref(),
            b"original-destination-payload",
            "bucket={bucket}: destination payload must remain untouched after 412"
        );

        // 3. In a versioned bucket, a delete marker counts as absent for If-None-Match: *
        if versioned {
            let del = s.client.delete(&existing_dst_url).send().await.unwrap();
            assert_eq!(del.status(), StatusCode::NO_CONTENT);
            assert_eq!(
                del.headers().get("x-amz-delete-marker").and_then(|v| v.to_str().ok()),
                Some("true")
            );

            let copy_after_dm = s
                .client
                .put(&existing_dst_url)
                .header("x-amz-copy-source", &copy_source)
                .header(IF_NONE_MATCH, "*")
                .send()
                .await
                .unwrap();
            assert_eq!(copy_after_dm.status(), StatusCode::OK);

            let get_revived = s.client.get(&existing_dst_url).send().await.unwrap();
            assert_eq!(get_revived.status(), StatusCode::OK);
            assert_eq!(get_revived.bytes().await.unwrap().as_ref(), b"copied-source-payload");
        }
    }
}

#[tokio::test]
async fn copy_object_weak_etag_exclusion() {
    let s = Server::start("weak_etag").await;
    s.create_bucket("weak-copy-bkt").await;

    let src_url = format!("{}/weak-copy-bkt/src.txt", s.url);
    let dst_url = format!("{}/weak-copy-bkt/dst.txt", s.url);

    let src_put = s.client.put(&src_url).body("replacement-body").send().await.unwrap();
    assert_eq!(src_put.status(), StatusCode::OK);
    let src_etag = src_put.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

    let dst_put = s.client.put(&dst_url).body("initial-body").send().await.unwrap();
    assert_eq!(dst_put.status(), StatusCode::OK);
    let dst_etag = dst_put.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(src_etag, dst_etag);

    // Strong comparison for If-Match excludes weak W/ and w/ ETags -> 412 PreconditionFailed
    for weak in [format!("W/{dst_etag}"), format!("w/{dst_etag}")] {
        let resp = s
            .client
            .put(&dst_url)
            .header("x-amz-copy-source", "/weak-copy-bkt/src.txt")
            .header(IF_MATCH, &weak)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::PRECONDITION_FAILED,
            "If-Match with weak ETag {weak} must fail with 412"
        );
        let xml = resp.text().await.unwrap();
        assert!(xml.contains("<Code>PreconditionFailed</Code>"), "body: {xml}");

        let check = s.client.get(&dst_url).send().await.unwrap();
        assert_eq!(check.headers().get(ETAG).and_then(|v| v.to_str().ok()), Some(dst_etag.as_str()));
        assert_eq!(check.bytes().await.unwrap().as_ref(), b"initial-body");
    }

    // Weak comparison for If-None-Match matches W/ and w/ against the live ETag -> 412 PreconditionFailed
    for weak in [format!("W/{dst_etag}"), format!("w/{dst_etag}")] {
        let resp = s
            .client
            .put(&dst_url)
            .header("x-amz-copy-source", "/weak-copy-bkt/src.txt")
            .header(IF_NONE_MATCH, &weak)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::PRECONDITION_FAILED,
            "If-None-Match with matching weak ETag {weak} must fail with 412"
        );
        let xml = resp.text().await.unwrap();
        assert!(xml.contains("<Code>PreconditionFailed</Code>"), "body: {xml}");

        let check = s.client.get(&dst_url).send().await.unwrap();
        assert_eq!(check.headers().get(ETAG).and_then(|v| v.to_str().ok()), Some(dst_etag.as_str()));
        assert_eq!(check.bytes().await.unwrap().as_ref(), b"initial-body");
    }

    // Weak If-None-Match with a non-matching ETag does not match -> 200 OK
    let resp_nonmatch = s
        .client
        .put(&dst_url)
        .header("x-amz-copy-source", "/weak-copy-bkt/src.txt")
        .header(IF_NONE_MATCH, "W/\"00000000000000000000000000000000\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp_nonmatch.status(), StatusCode::OK);

    let check_after = s.client.get(&dst_url).send().await.unwrap();
    assert_eq!(check_after.headers().get(ETAG).and_then(|v| v.to_str().ok()), Some(src_etag.as_str()));
    assert_eq!(check_after.bytes().await.unwrap().as_ref(), b"replacement-body");

    // Control: strong If-Match with the current ETag succeeds -> 200 OK
    let resp_strong = s
        .client
        .put(&dst_url)
        .header("x-amz-copy-source", "/weak-copy-bkt/src.txt")
        .header(IF_MATCH, &src_etag)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_strong.status(), StatusCode::OK);
}
