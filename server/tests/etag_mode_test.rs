//! End-to-end tests for `--etag-mode md5|write-unique` (`AWANFS_ETAG_MODE`, #898):
//! prevents `A -> B -> A` `If-Match` CAS collisions on unencrypted and multipart objects
//! while preserving exact ETag consistency across `PUT`, `HEAD`, `GET`, `Range`/`If-Range`,
//! `CopyObject`, `CompleteMultipartUpload`, `ListObjects`, `ListObjectsV2`, `ListObjectVersions`,
//! `GetObjectAttributes`, `DeleteObject`, `DeleteObjects`, volume compaction, and server restart.

use reqwest::header::{ETAG, IF_MATCH, IF_NONE_MATCH, IF_RANGE, RANGE};
use reqwest::StatusCode;
use s3_server::{compute_md5, start_s3_reactor, EtagMode, S3ServiceState};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_etag_mode_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        id
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct RunningServer {
    state: Arc<S3ServiceState>,
    url: String,
    client: reqwest::Client,
    handle: Option<s3_server::ServerHandle>,
}

impl RunningServer {
    async fn start_on(dir: &Path, mode: EtagMode) -> Self {
        let mut st = S3ServiceState::with_data_dir(dir);
        st.etag_mode = mode;
        st.multipart.enforce_min_part_size.store(false, Ordering::SeqCst);
        let state = Arc::new(st);
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&state)).await.expect("start reactor");
        let url = format!("http://{}", handle.local_addr);
        Self {
            state,
            url,
            client: reqwest::Client::new(),
            handle: Some(handle),
        }
    }

    async fn stop(mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.shutdown_gracefully(Duration::from_secs(5)).await;
        }
        let _ = self.state.sync_all_volumes();
        drop(self);
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(h) = self.handle.take() {
            h.shutdown();
        }
    }
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

fn unescape_xml_quotes(s: &str) -> String {
    s.replace("&quot;", "\"")
}

fn assert_quoted_32_hex(etag: &str) {
    assert!(etag.starts_with('"') && etag.ends_with('"'), "ETag must be quoted: {etag}");
    let inner = &etag[1..etag.len() - 1];
    assert_eq!(inner.len(), 32, "single-part ETag inner must be 32 hex chars: {etag}");
    assert!(
        inner.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "ETag must be lowercase hex: {etag}"
    );
}

fn assert_quoted_multipart_etag(etag: &str, parts: usize) {
    assert!(etag.starts_with('"') && etag.ends_with('"'), "multipart ETag must be quoted: {etag}");
    let inner = &etag[1..etag.len() - 1];
    let suffix = format!("-{parts}");
    let prefix = inner
        .strip_suffix(&suffix)
        .unwrap_or_else(|| panic!("multipart ETag must end with {suffix}: {etag}"));
    assert_eq!(prefix.len(), 32, "multipart ETag prefix must be 32 hex chars: {etag}");
    assert!(
        prefix.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "multipart ETag prefix must be lowercase hex: {etag}"
    );
}

fn awanfs_cmd(args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    c.args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("AWANFS_") || k.starts_with("S3_") || k.starts_with("AWAN_S3_") {
            c.env_remove(k);
        }
    }
    c.env("AWANFS_LOG", "off");
    for (k, v) in env {
        c.env(k, v);
    }
    c
}

fn run_to_exit(mut cmd: Command, dir: &Path, label: &str) -> (Option<i32>, String, String) {
    let out_p = dir.join(format!("{label}.out"));
    let err_p = dir.join(format!("{label}.err"));
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&out_p).unwrap())
        .stderr(std::fs::File::create(&err_p).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let code = loop {
        if let Some(st) = child.try_wait().unwrap() {
            break st.code();
        }
        assert!(Instant::now() < deadline, "command {label} timed out");
        std::thread::sleep(Duration::from_millis(20));
    };
    (
        code,
        std::fs::read_to_string(&out_p).unwrap_or_default(),
        std::fs::read_to_string(&err_p).unwrap_or_default(),
    )
}

async fn assert_all_read_surfaces_match(client: &reqwest::Client, url: &str, bucket: &str, key: &str, want_etag: &str) {
    let want_bare = want_etag.trim_matches('"');

    let head = client.head(format!("{url}/{bucket}/{key}")).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers().get(ETAG).and_then(|v| v.to_str().ok()),
        Some(want_etag),
        "HEAD ETag mismatch for {bucket}/{key}"
    );

    let get = client.get(format!("{url}/{bucket}/{key}")).send().await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(
        get.headers().get(ETAG).and_then(|v| v.to_str().ok()),
        Some(want_etag),
        "GET ETag mismatch for {bucket}/{key}"
    );

    let list_v1 = client
        .get(format!("{url}/{bucket}?prefix={key}"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let v1_etag = unescape_xml_quotes(&extract_xml_tag(&list_v1, "ETag").expect("ListObjects ETag"));
    assert_eq!(v1_etag, want_etag, "ListObjects v1 ETag mismatch: {list_v1}");

    let list_v2 = client
        .get(format!("{url}/{bucket}?list-type=2&prefix={key}"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let v2_etag = unescape_xml_quotes(&extract_xml_tag(&list_v2, "ETag").expect("ListObjectsV2 ETag"));
    assert_eq!(v2_etag, want_etag, "ListObjectsV2 ETag mismatch: {list_v2}");

    let attrs = client
        .get(format!("{url}/{bucket}/{key}?attributes"))
        .header("x-amz-object-attributes", "ETag")
        .send()
        .await
        .unwrap();
    assert_eq!(attrs.status(), StatusCode::OK);
    let attrs_xml = attrs.text().await.unwrap();
    let attrs_etag = extract_xml_tag(&attrs_xml, "ETag").expect("GetObjectAttributes ETag");
    assert_eq!(attrs_etag, want_bare, "GetObjectAttributes ETag mismatch: {attrs_xml}");
}

#[tokio::test]
async fn write_unique_prevents_aba_put_if_match_and_survives_restart_and_compaction() {
    let dir = temp_dir("put_aba");
    let _guard = DirGuard(dir.clone());
    let payload_a = b"identical-payload-A-for-aba-cas-test";
    let payload_b = b"different-payload-B-intervening-write";
    let payload_c = b"stale-writer-payload-C-must-fail-412";
    let (_, _, md5_a_hex, md5_a_raw) = compute_md5(payload_a);
    let md5_a_quoted = format!("\"{md5_a_hex}\"");
    let md5_a_b64 = s3_server::digest::base64_encode(&md5_a_raw);

    let (e1, e3, s1, s3) = {
        let srv = RunningServer::start_on(&dir, EtagMode::WriteUnique).await;
        // Small volume span so we can force a real volume rollover + compaction pass.
        srv.state.set_volume_span(512 * 1024);
        assert_eq!(
            srv.client.put(format!("{}/aba-bucket", srv.url)).send().await.unwrap().status(),
            StatusCode::OK
        );

        // Content-MD5 still validates payload integrity even under write-unique mode.
        let bad_md5 = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .header("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==")
            .body(payload_a.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(bad_md5.status(), StatusCode::BAD_REQUEST);
        assert!(bad_md5.text().await.unwrap().contains("<Code>BadDigest</Code>"));

        // PUT(A) with valid Content-MD5 -> e1
        let put1 = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .header("content-md5", &md5_a_b64)
            .body(payload_a.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(put1.status(), StatusCode::OK);
        let e1 = put1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_quoted_32_hex(&e1);
        assert_ne!(e1, md5_a_quoted, "write-unique ETag must not equal raw MD5");

        // PUT(B) -> e2
        let put2 = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .body(payload_b.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(put2.status(), StatusCode::OK);
        let e2 = put2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_quoted_32_hex(&e2);
        assert_ne!(e1, e2);

        // PUT(A) -> e3 (ABA return to identical bytes)
        let put3 = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .body(payload_a.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(put3.status(), StatusCode::OK);
        let e3 = put3.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_quoted_32_hex(&e3);
        assert_ne!(e1, e3, "A -> B -> A must produce distinct ETags in write-unique mode");
        assert_ne!(e2, e3);
        assert_ne!(e3, md5_a_quoted);

        // Stale writer holding e1 MUST fail closed with 412 PreconditionFailed!
        let stale_put = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .header(IF_MATCH, &e1)
            .body(payload_c.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(stale_put.status(), StatusCode::PRECONDITION_FAILED);
        assert!(stale_put.text().await.unwrap().contains("<Code>PreconditionFailed</Code>"));

        // If-None-Match: * fails closed with 412.
        let inm_put = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .header(IF_NONE_MATCH, "*")
            .body(payload_c.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(inm_put.status(), StatusCode::PRECONDITION_FAILED);

        // Read/HEAD/Range/If-Range/Delete preconditions against stale e1 vs current e3.
        assert_eq!(
            srv.client
                .get(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_MATCH, &e1)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            srv.client
                .head(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_MATCH, &e1)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            srv.client
                .get(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_NONE_MATCH, &e3)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_MODIFIED
        );
        assert_eq!(
            srv.client
                .head(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_NONE_MATCH, &e3)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_MODIFIED
        );
        // If-Range with stale e1 falls back to 200 full body; current e3 serves 206.
        let stale_range = srv
            .client
            .get(format!("{}/aba-bucket/obj", srv.url))
            .header(RANGE, "bytes=0-3")
            .header(IF_RANGE, &e1)
            .send()
            .await
            .unwrap();
        assert_eq!(stale_range.status(), StatusCode::OK);
        assert_eq!(stale_range.bytes().await.unwrap().as_ref(), payload_a);
        let cur_range = srv
            .client
            .get(format!("{}/aba-bucket/obj", srv.url))
            .header(RANGE, "bytes=0-3")
            .header(IF_RANGE, &e3)
            .send()
            .await
            .unwrap();
        assert_eq!(cur_range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(cur_range.bytes().await.unwrap().as_ref(), &payload_a[0..4]);

        // Conditional DELETE with stale e1 MUST fail closed with 412.
        let stale_del = srv
            .client
            .delete(format!("{}/aba-bucket/obj", srv.url))
            .header(IF_MATCH, &e1)
            .send()
            .await
            .unwrap();
        assert_eq!(stale_del.status(), StatusCode::PRECONDITION_FAILED);

        // CopyObject source precondition with stale e1 -> 412; with e3 -> 200.
        let stale_cp = srv
            .client
            .put(format!("{}/aba-bucket/cp-check", srv.url))
            .header("x-amz-copy-source", "/aba-bucket/obj")
            .header("x-amz-copy-source-if-match", &e1)
            .send()
            .await
            .unwrap();
        assert_eq!(stale_cp.status(), StatusCode::PRECONDITION_FAILED);
        let ok_cp = srv
            .client
            .put(format!("{}/aba-bucket/cp-check", srv.url))
            .header("x-amz-copy-source", "/aba-bucket/obj")
            .header("x-amz-copy-source-if-match", &e3)
            .send()
            .await
            .unwrap();
        assert_eq!(ok_cp.status(), StatusCode::OK);
        assert_eq!(
            srv.client
                .delete(format!("{}/aba-bucket/cp-check", srv.url))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );

        assert_all_read_surfaces_match(&srv.client, &srv.url, "aba-bucket", "obj", &e3).await;

        // 0-byte object ABA prevention (must not stick to d41d8cd98f00b204e9800998ecf8427e).
        let z1_resp = srv
            .client
            .put(format!("{}/aba-bucket/zero", srv.url))
            .header(reqwest::header::CONTENT_LENGTH, "0")
            .body(Vec::new())
            .send()
            .await
            .unwrap();
        assert_eq!(z1_resp.status(), StatusCode::OK);
        let z1 = z1_resp.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_quoted_32_hex(&z1);
        assert_ne!(z1, "\"d41d8cd98f00b204e9800998ecf8427e\"");
        let z2_resp = srv
            .client
            .put(format!("{}/aba-bucket/zero", srv.url))
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(z2_resp.status(), StatusCode::OK);
        let z3_resp = srv
            .client
            .put(format!("{}/aba-bucket/zero", srv.url))
            .header(reqwest::header::CONTENT_LENGTH, "0")
            .body(Vec::new())
            .send()
            .await
            .unwrap();
        assert_eq!(z3_resp.status(), StatusCode::OK);
        let z3 = z3_resp.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_ne!(z1, z3, "0-byte ABA must yield distinct ETags");
        assert_eq!(
            srv.client
                .put(format!("{}/aba-bucket/zero", srv.url))
                .header(IF_MATCH, &z1)
                .body("stale")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );

        // Force volume rollover so `aba-bucket/obj` lives in a sealed older volume, then compact it!
        let filler = vec![b'F'; 200 * 1024];
        for i in 0..4 {
            let r = srv
                .client
                .put(format!("{}/aba-bucket/filler-{i}", srv.url))
                .body(filler.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            let _ = srv
                .client
                .delete(format!("{}/aba-bucket/filler-{i}", srv.url))
                .send()
                .await
                .unwrap();
        }
        let report = srv.state.compact_oldest_volume().await.expect("compact oldest volume");
        assert!(
            report.live_needles_copied >= 1 && report.volume_removed,
            "compaction must relocate live needles and unlink old volume: {report:?}"
        );

        // After compaction, every surface STILL returns exact e3 and rejects stale e1!
        assert_all_read_surfaces_match(&srv.client, &srv.url, "aba-bucket", "obj", &e3).await;
        assert_eq!(
            srv.client
                .put(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_MATCH, &e1)
                .body(payload_c.as_slice())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );

        // Streamed PUT (> 4 MiB STREAM_PUT_MIN) ABA prevention.
        srv.state.set_volume_span(64 * 1024 * 1024);
        let big_a = vec![b'A'; 4 * 1024 * 1024 + 4096];
        let big_b = vec![b'B'; 4 * 1024 * 1024 + 4096];
        let (_, _, big_a_md5, _) = compute_md5(&big_a);
        let s1 = srv
            .client
            .put(format!("{}/aba-bucket/stream-obj", srv.url))
            .body(big_a.clone())
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_quoted_32_hex(&s1);
        assert_ne!(s1, format!("\"{big_a_md5}\""));
        let _ = srv
            .client
            .put(format!("{}/aba-bucket/stream-obj", srv.url))
            .body(big_b)
            .send()
            .await
            .unwrap();
        let s3 = srv
            .client
            .put(format!("{}/aba-bucket/stream-obj", srv.url))
            .body(big_a)
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_quoted_32_hex(&s3);
        assert_ne!(s1, s3, "streamed PUT A -> B -> A must produce distinct ETags");
        assert_eq!(
            srv.client
                .put(format!("{}/aba-bucket/stream-obj", srv.url))
                .header(IF_MATCH, &s1)
                .body("stale-stream")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_all_read_surfaces_match(&srv.client, &srv.url, "aba-bucket", "stream-obj", &s3).await;

        srv.stop().await;
        (e1, e3, s1, s3)
    };

    // Restart server on the same data_dir and verify ETags & ABA protection persist identically!
    {
        let srv = RunningServer::start_on(&dir, EtagMode::WriteUnique).await;
        assert_all_read_surfaces_match(&srv.client, &srv.url, "aba-bucket", "obj", &e3).await;
        assert_all_read_surfaces_match(&srv.client, &srv.url, "aba-bucket", "stream-obj", &s3).await;

        let get_after = srv.client.get(format!("{}/aba-bucket/obj", srv.url)).send().await.unwrap();
        assert_eq!(get_after.status(), StatusCode::OK);
        assert_eq!(get_after.bytes().await.unwrap().as_ref(), payload_a);

        // Stale e1 & s1 STILL fail with 412 after restart.
        assert_eq!(
            srv.client
                .put(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_MATCH, &e1)
                .body(payload_c.as_slice())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            srv.client
                .put(format!("{}/aba-bucket/stream-obj", srv.url))
                .header(IF_MATCH, &s1)
                .body("stale-after-restart")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );

        // Fresh PUT(A) after restart must still produce a brand-new ETag (CSPRNG salt beats counter reset).
        let put4 = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .header(IF_MATCH, &e3)
            .body(payload_a.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(put4.status(), StatusCode::OK);
        let e4 = put4.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_ne!(e4, e3);
        assert_ne!(e4, e1);

        // Stale e3 now fails closed; current e4 succeeds!
        assert_eq!(
            srv.client
                .put(format!("{}/aba-bucket/obj", srv.url))
                .header(IF_MATCH, &e3)
                .body(payload_c.as_slice())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        let ok_cas = srv
            .client
            .put(format!("{}/aba-bucket/obj", srv.url))
            .header(IF_MATCH, &e4)
            .body(payload_c.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(ok_cas.status(), StatusCode::OK);
        srv.stop().await;
    }

    // Negative control: default `md5` mode collides on A -> B -> A (`e1 == e3 == md5(A)`)
    // and allows stale `If-Match: e1` to succeed with 200 OK.
    {
        let md5_dir = temp_dir("put_aba_md5_neg");
        let _md5_guard = DirGuard(md5_dir.clone());
        let srv = RunningServer::start_on(&md5_dir, EtagMode::Md5).await;
        assert_eq!(
            srv.client.put(format!("{}/md5-bucket", srv.url)).send().await.unwrap().status(),
            StatusCode::OK
        );
        let m1 = srv
            .client
            .put(format!("{}/md5-bucket/obj", srv.url))
            .body(payload_a.as_slice())
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let _ = srv
            .client
            .put(format!("{}/md5-bucket/obj", srv.url))
            .body(payload_b.as_slice())
            .send()
            .await
            .unwrap();
        let m3 = srv
            .client
            .put(format!("{}/md5-bucket/obj", srv.url))
            .body(payload_a.as_slice())
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(m1, md5_a_quoted, "default md5 mode must return exact content MD5");
        assert_eq!(m1, m3, "default md5 mode collides on identical A -> B -> A bytes");
        let stale_ok = srv
            .client
            .put(format!("{}/md5-bucket/obj", srv.url))
            .header(IF_MATCH, &m1)
            .body(payload_c.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(
            stale_ok.status(),
            StatusCode::OK,
            "negative control: default md5 mode lets stale If-Match succeed after ABA"
        );
        srv.stop().await;
    }
}

async fn run_two_part_upload(
    client: &reqwest::Client,
    url: &str,
    bucket: &str,
    key: &str,
    p1: &[u8],
    p2: &[u8],
) -> (String, String) {
    let init = client
        .post(format!("{url}/{bucket}/{key}?uploads"))
        .send()
        .await
        .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    let init_xml = init.text().await.unwrap();
    let upload_id = extract_xml_tag(&init_xml, "UploadId").expect("UploadId");

    let up1 = client
        .put(format!("{url}/{bucket}/{key}?partNumber=1&uploadId={upload_id}"))
        .body(p1.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(up1.status(), StatusCode::OK);
    let e_p1 = up1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

    let up2 = client
        .put(format!("{url}/{bucket}/{key}?partNumber=2&uploadId={upload_id}"))
        .body(p2.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(up2.status(), StatusCode::OK);
    let e_p2 = up2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

    let complete_body = format!(
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>{e_p1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{e_p2}</ETag></Part>\
         </CompleteMultipartUpload>"
    );
    let cmp = client
        .post(format!("{url}/{bucket}/{key}?uploadId={upload_id}"))
        .body(complete_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(cmp.status(), StatusCode::OK);
    let hdr_etag = cmp.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    let cmp_xml = cmp.text().await.unwrap();
    let xml_etag = unescape_xml_quotes(&extract_xml_tag(&cmp_xml, "ETag").expect("CompleteMultipartUpload ETag"));
    assert_eq!(hdr_etag, xml_etag, "CompleteMultipartUpload header and XML ETag must match");

    // Idempotent retry on the same uploadId MUST return the exact same ETag.
    let retry = client
        .post(format!("{url}/{bucket}/{key}?uploadId={upload_id}"))
        .body(complete_body)
        .send()
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::OK);
    let retry_etag = retry.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_eq!(retry_etag, hdr_etag, "idempotent CompleteMultipartUpload retry must return identical ETag");

    (upload_id, hdr_etag)
}

#[tokio::test]
async fn write_unique_copy_object_and_multipart_prevent_aba_across_restart_and_compaction() {
    let dir = temp_dir("copy_mp_aba");
    let _guard = DirGuard(dir.clone());
    let src_payload = b"copy-source-payload-bytes-A";
    let part1 = b"multipart-part-one-bytes-111111";
    let part2 = b"multipart-part-two-bytes-222222";

    let (c1, m2, mp1, mp3, v1_etag, v2_etag) = {
        let srv = RunningServer::start_on(&dir, EtagMode::WriteUnique).await;
        srv.state.set_volume_span(512 * 1024);
        assert_eq!(
            srv.client.put(format!("{}/cp-bucket", srv.url)).send().await.unwrap().status(),
            StatusCode::OK
        );

        // 1. CopyObject cross-key ABA + same-key metadata replace ABA.
        let src_put = srv
            .client
            .put(format!("{}/cp-bucket/src", srv.url))
            .body(src_payload.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(src_put.status(), StatusCode::OK);
        let src_etag = src_put.headers().get(ETAG).unwrap().to_str().unwrap().to_string();

        let cp1 = srv
            .client
            .put(format!("{}/cp-bucket/dst", srv.url))
            .header("x-amz-copy-source", "/cp-bucket/src")
            .send()
            .await
            .unwrap();
        assert_eq!(cp1.status(), StatusCode::OK);
        let c1 = cp1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        let cp1_xml = cp1.text().await.unwrap();
        assert_eq!(unescape_xml_quotes(&extract_xml_tag(&cp1_xml, "ETag").unwrap()), c1);
        assert_quoted_32_hex(&c1);
        assert_ne!(c1, src_etag, "CopyObject must derive a fresh write-unique ETag");

        let _ = srv
            .client
            .put(format!("{}/cp-bucket/dst", srv.url))
            .body("intervening-B")
            .send()
            .await
            .unwrap();

        let cp3 = srv
            .client
            .put(format!("{}/cp-bucket/dst", srv.url))
            .header("x-amz-copy-source", "/cp-bucket/src")
            .send()
            .await
            .unwrap();
        assert_eq!(cp3.status(), StatusCode::OK);
        let c3 = cp3.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_quoted_32_hex(&c3);
        assert_ne!(c1, c3, "CopyObject A -> B -> A must produce distinct ETags");
        assert_ne!(c3, src_etag);

        assert_eq!(
            srv.client
                .put(format!("{}/cp-bucket/dst", srv.url))
                .header(IF_MATCH, &c1)
                .body("stale-copy-cas")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );

        // Same-key metadata REPLACE copy must also produce a distinct write-unique ETag!
        let meta1 = srv
            .client
            .put(format!("{}/cp-bucket/dst", srv.url))
            .header("x-amz-copy-source", "/cp-bucket/dst")
            .header("x-amz-metadata-directive", "REPLACE")
            .header("x-amz-meta-k", "v1")
            .send()
            .await
            .unwrap();
        assert_eq!(meta1.status(), StatusCode::OK);
        let m1 = meta1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_ne!(m1, c3);

        let meta2 = srv
            .client
            .put(format!("{}/cp-bucket/dst", srv.url))
            .header("x-amz-copy-source", "/cp-bucket/dst")
            .header("x-amz-metadata-directive", "REPLACE")
            .header("x-amz-meta-k", "v1")
            .header(IF_MATCH, &m1)
            .send()
            .await
            .unwrap();
        assert_eq!(meta2.status(), StatusCode::OK);
        let m2 = meta2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        assert_ne!(m2, m1);
        assert_eq!(
            srv.client
                .put(format!("{}/cp-bucket/dst", srv.url))
                .header(IF_MATCH, &m1)
                .body("stale-meta-cas")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_all_read_surfaces_match(&srv.client, &srv.url, "cp-bucket", "dst", &m2).await;

        // 2. CompleteMultipartUpload ABA prevention + `-2` suffix + read/list/attributes/delete parity.
        let (_, mp1) = run_two_part_upload(&srv.client, &srv.url, "cp-bucket", "mp-obj", part1, part2).await;
        assert_quoted_multipart_etag(&mp1, 2);

        let _ = srv
            .client
            .put(format!("{}/cp-bucket/mp-obj", srv.url))
            .body("intervening-single-B")
            .send()
            .await
            .unwrap();

        let (_, mp3) = run_two_part_upload(&srv.client, &srv.url, "cp-bucket", "mp-obj", part1, part2).await;
        assert_quoted_multipart_etag(&mp3, 2);
        assert_ne!(mp1, mp3, "CompleteMultipartUpload A -> B -> A must produce distinct ETags");

        // Stale mp1 fails closed on PUT If-Match and DeleteObject If-Match.
        assert_eq!(
            srv.client
                .put(format!("{}/cp-bucket/mp-obj", srv.url))
                .header(IF_MATCH, &mp1)
                .body("stale-mp-cas")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            srv.client
                .delete(format!("{}/cp-bucket/mp-obj", srv.url))
                .header(IF_MATCH, &mp1)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        // Batch DeleteObjects with stale ETag reports PreconditionFailed in <Error> and keeps object!
        let batch_xml = format!(
            "<Delete><Object><Key>mp-obj</Key><ETag>{mp1}</ETag></Object></Delete>"
        );
        let (_, _, _, batch_md5) = compute_md5(batch_xml.as_bytes());
        let batch_resp = srv
            .client
            .post(format!("{}/cp-bucket?delete", srv.url))
            .header("content-md5", s3_server::digest::base64_encode(&batch_md5))
            .body(batch_xml)
            .send()
            .await
            .unwrap();
        assert_eq!(batch_resp.status(), StatusCode::OK);
        let batch_body = batch_resp.text().await.unwrap();
        assert!(
            batch_body.contains("<Code>PreconditionFailed</Code>"),
            "DeleteObjects with stale ETag must report PreconditionFailed: {batch_body}"
        );
        assert_all_read_surfaces_match(&srv.client, &srv.url, "cp-bucket", "mp-obj", &mp3).await;

        // 3. Versioned bucket: two identical PUTs yield distinct ETags in ListObjectVersions + GET ?versionId.
        assert_eq!(
            srv.client.put(format!("{}/ver-bucket", srv.url)).send().await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            srv.client
                .put(format!("{}/ver-bucket?versioning", srv.url))
                .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let vp1 = srv
            .client
            .put(format!("{}/ver-bucket/same", srv.url))
            .body(src_payload.as_slice())
            .send()
            .await
            .unwrap();
        let v1_etag = vp1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        let v1_id = vp1.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();
        let vp2 = srv
            .client
            .put(format!("{}/ver-bucket/same", srv.url))
            .body(src_payload.as_slice())
            .send()
            .await
            .unwrap();
        let v2_etag = vp2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
        let v2_id = vp2.headers().get("x-amz-version-id").unwrap().to_str().unwrap().to_string();
        assert_ne!(v1_etag, v2_etag);
        assert_ne!(v1_id, v2_id);

        let lv_xml = srv
            .client
            .get(format!("{}/ver-bucket?versions", srv.url))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(lv_xml.contains(v1_etag.trim_matches('"')), "ListObjectVersions missing v1 ETag: {lv_xml}");
        assert!(lv_xml.contains(v2_etag.trim_matches('"')), "ListObjectVersions missing v2 ETag: {lv_xml}");

        // 4. Compact volume holding dst, mp-obj, and ver-bucket/same.
        let filler = vec![b'Z'; 200 * 1024];
        for i in 0..4 {
            assert_eq!(
                srv.client
                    .put(format!("{}/cp-bucket/pad-{i}", srv.url))
                    .body(filler.clone())
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
            let _ = srv
                .client
                .delete(format!("{}/cp-bucket/pad-{i}", srv.url))
                .send()
                .await
                .unwrap();
        }
        let rep = srv.state.compact_oldest_volume().await.expect("compact volume");
        assert!(rep.live_needles_copied >= 1 && rep.volume_removed, "compaction failed: {rep:?}");

        // Streamed CopyObject (> 4 MiB) ABA check.
        srv.state.set_volume_span(64 * 1024 * 1024);
        let big = vec![b'K'; 4 * 1024 * 1024 + 8192];
        let big_src_etag = srv
            .client
            .put(format!("{}/cp-bucket/big-src", srv.url))
            .body(big)
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let big_c1 = srv
            .client
            .put(format!("{}/cp-bucket/big-dst", srv.url))
            .header("x-amz-copy-source", "/cp-bucket/big-src")
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let _ = srv
            .client
            .put(format!("{}/cp-bucket/big-dst", srv.url))
            .body("tiny-B")
            .send()
            .await
            .unwrap();
        let big_c3 = srv
            .client
            .put(format!("{}/cp-bucket/big-dst", srv.url))
            .header("x-amz-copy-source", "/cp-bucket/big-src")
            .send()
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(big_c1, big_src_etag);
        assert_ne!(big_c1, big_c3, "streamed CopyObject A -> B -> A must produce distinct ETags");
        assert_eq!(
            srv.client
                .put(format!("{}/cp-bucket/big-dst", srv.url))
                .header(IF_MATCH, &big_c1)
                .body("stale-big-copy")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_all_read_surfaces_match(&srv.client, &srv.url, "cp-bucket", "big-dst", &big_c3).await;

        srv.stop().await;
        (c1, m2, mp1, mp3, v1_etag, v2_etag)
    };

    // Restart and verify CopyObject, CompleteMultipartUpload, and versioned ETags all survived!
    {
        let srv = RunningServer::start_on(&dir, EtagMode::WriteUnique).await;
        assert_all_read_surfaces_match(&srv.client, &srv.url, "cp-bucket", "dst", &m2).await;
        assert_all_read_surfaces_match(&srv.client, &srv.url, "cp-bucket", "mp-obj", &mp3).await;

        assert_eq!(
            srv.client
                .put(format!("{}/cp-bucket/dst", srv.url))
                .header(IF_MATCH, &c1)
                .body("stale-after-restart")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            srv.client
                .delete(format!("{}/cp-bucket/mp-obj", srv.url))
                .header(IF_MATCH, &mp1)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::PRECONDITION_FAILED
        );
        // Deleting mp-obj with its true current ETag mp3 succeeds!
        assert_eq!(
            srv.client
                .delete(format!("{}/cp-bucket/mp-obj", srv.url))
                .header(IF_MATCH, &mp3)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );

        let lv_xml = srv
            .client
            .get(format!("{}/ver-bucket?versions", srv.url))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(lv_xml.contains(v1_etag.trim_matches('"')), "post-restart versions missing v1: {lv_xml}");
        assert!(lv_xml.contains(v2_etag.trim_matches('"')), "post-restart versions missing v2: {lv_xml}");
        srv.stop().await;
    }

    // Negative control: default `md5` mode collides on identical multipart uploads and CopyObject.
    {
        let md5_dir = temp_dir("copy_mp_md5_neg");
        let _md5_guard = DirGuard(md5_dir.clone());
        let srv = RunningServer::start_on(&md5_dir, EtagMode::Md5).await;
        assert_eq!(
            srv.client.put(format!("{}/md5-mp", srv.url)).send().await.unwrap().status(),
            StatusCode::OK
        );
        let (_, m_mp1) = run_two_part_upload(&srv.client, &srv.url, "md5-mp", "k", part1, part2).await;
        let _ = srv.client.put(format!("{}/md5-mp/k", srv.url)).body("B").send().await.unwrap();
        let (_, m_mp3) = run_two_part_upload(&srv.client, &srv.url, "md5-mp", "k", part1, part2).await;
        assert_eq!(m_mp1, m_mp3, "default md5 mode produces identical multipart composite ETag");
        assert_eq!(
            srv.client
                .put(format!("{}/md5-mp/k", srv.url))
                .header(IF_MATCH, &m_mp1)
                .body("stale-ok-in-md5")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        srv.stop().await;
    }
}

#[tokio::test]
async fn cli_and_env_etag_mode_parsing_and_live_binary_e2e() {
    let dir = temp_dir("cli_etag_mode");
    let _guard = DirGuard(dir.clone());

    // 1. --help documents --etag-mode and AWANFS_ETAG_MODE.
    let (code, help_out, help_err) = run_to_exit(awanfs_cmd(&["--help"], &[]), &dir, "help");
    assert_eq!(code, Some(0), "help failed: {help_err}");
    assert!(help_out.contains("--etag-mode"), "--help must document --etag-mode: {help_out}");
    assert!(help_out.contains("AWANFS_ETAG_MODE"), "--help must document AWANFS_ETAG_MODE: {help_out}");

    // 2. check-config accepts md5 and write-unique via CLI and env, and CLI overrides env.
    for (label, args, env) in [
        ("ok_md5_flag", vec!["check-config", "--allow-anonymous", "--etag-mode", "md5"], vec![]),
        ("ok_wu_flag", vec!["check-config", "--allow-anonymous", "--etag-mode", "write-unique"], vec![]),
        ("ok_wu_env", vec!["check-config", "--allow-anonymous"], vec![("AWANFS_ETAG_MODE", "write-unique")]),
        (
            "ok_flag_overrides_env",
            vec!["check-config", "--allow-anonymous", "--etag-mode", "md5"],
            vec![("AWANFS_ETAG_MODE", "invalid-env")],
        ),
    ] {
        let (c, out, err) = run_to_exit(awanfs_cmd(&args, &env), &dir, label);
        assert_eq!(c, Some(0), "{label} expected exit 0: stdout={out} stderr={err}");
    }

    // 3. Invalid or missing --etag-mode / AWANFS_ETAG_MODE fails closed with exit 2.
    for (label, args, env, needle) in [
        ("bad_flag", vec!["check-config", "--allow-anonymous", "--etag-mode", "bogus"], vec![], "etag-mode"),
        ("missing_val", vec!["check-config", "--allow-anonymous", "--etag-mode"], vec![], "etag-mode"),
        ("bad_env", vec!["check-config", "--allow-anonymous"], vec![("AWANFS_ETAG_MODE", "MD5")], "etag-mode"),
        ("empty_env", vec!["check-config", "--allow-anonymous"], vec![("AWANFS_ETAG_MODE", "")], "etag-mode"),
    ] {
        let (c, out, err) = run_to_exit(awanfs_cmd(&args, &env), &dir, label);
        assert_eq!(c, Some(2), "{label} expected exit 2: stdout={out} stderr={err}");
        assert!(
            out.contains(&format!("error: {needle}:")),
            "{label} stdout must report error: {needle}: got {out}"
        );
    }

    // 4. Live binary refuses invalid --etag-mode with exit 2 and diagnostic on stderr.
    let (bad_code, _bad_out, bad_err) = run_to_exit(
        awanfs_cmd(&["--port", "0", "--allow-anonymous", "--etag-mode", "unknown"], &[]),
        &dir,
        "daemon_bad",
    );
    assert_eq!(bad_code, Some(2), "daemon must exit 2 on unknown --etag-mode, stderr={bad_err}");
    assert!(
        bad_err.contains("--etag-mode must be md5 or write-unique"),
        "stderr must explain valid modes: {bad_err}"
    );

    // 5. Spawn real `awanfs` binary with `--etag-mode write-unique`, perform ABA PUTs,
    // stop cleanly, restart with `AWANFS_ETAG_MODE=write-unique`, verify ETag persistence!
    let data_dir = dir.join("live-data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let client = reqwest::Client::new();

    let spawn_live = |args: &[&str], env: &[(&str, &str)], log_name: &str| -> (std::process::Child, String) {
        let stderr_path = dir.join(log_name);
        let mut child = awanfs_cmd(args, env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&stderr_path).unwrap())
            .spawn()
            .unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut line = String::new();
        let mut base_url = None;
        while Instant::now() < deadline {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if let Some(idx) = line.find("http://") {
                let rest = &line[idx..];
                let url = rest.split_whitespace().next().unwrap().to_string();
                base_url = Some(url);
                break;
            }
        }
        // Drain stdout in a detached thread so the binary never blocks on a full stdout pipe.
        std::thread::spawn(move || {
            let mut sink = String::new();
            while reader.read_line(&mut sink).unwrap_or(0) > 0 {
                sink.clear();
            }
        });
        let Some(url) = base_url else {
            let _ = child.kill();
            let _ = child.wait();
            let err_txt = std::fs::read_to_string(&stderr_path).unwrap_or_default();
            panic!("awanfs failed to print listening URL ({log_name}): {err_txt}");
        };
        (child, url)
    };

    let data_str = data_dir.to_str().unwrap();
    let (mut child1, url1) = spawn_live(
        &["--port", "0", "--allow-anonymous", "--data-dir", data_str, "--etag-mode", "write-unique"],
        &[],
        "live1.stderr",
    );
    assert_eq!(client.put(format!("{url1}/live-bkt")).send().await.unwrap().status(), StatusCode::OK);
    let e1 = client
        .put(format!("{url1}/live-bkt/k"))
        .body("payload-A")
        .send()
        .await
        .unwrap()
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let _ = client.put(format!("{url1}/live-bkt/k")).body("payload-B").send().await.unwrap();
    let e3 = client
        .put(format!("{url1}/live-bkt/k"))
        .body("payload-A")
        .send()
        .await
        .unwrap()
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(e1, e3, "live binary --etag-mode write-unique must prevent ABA collision");
    assert_eq!(
        client
            .put(format!("{url1}/live-bkt/k"))
            .header(IF_MATCH, &e1)
            .body("stale-C")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PRECONDITION_FAILED
    );
    let _ = child1.kill();
    let _ = child1.wait();

    // Restart with env var `AWANFS_ETAG_MODE=write-unique`.
    let (mut child2, url2) = spawn_live(
        &["--port", "0", "--allow-anonymous", "--data-dir", data_str],
        &[("AWANFS_ETAG_MODE", "write-unique")],
        "live2.stderr",
    );
    let head2 = client.head(format!("{url2}/live-bkt/k")).send().await.unwrap();
    assert_eq!(head2.status(), StatusCode::OK);
    assert_eq!(head2.headers().get(ETAG).and_then(|v| v.to_str().ok()), Some(e3.as_str()));
    assert_eq!(
        client
            .put(format!("{url2}/live-bkt/k"))
            .header(IF_MATCH, &e1)
            .body("stale-C-after-restart")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PRECONDITION_FAILED
    );
    let ok2 = client
        .put(format!("{url2}/live-bkt/k"))
        .header(IF_MATCH, &e3)
        .body("payload-A")
        .send()
        .await
        .unwrap();
    assert_eq!(ok2.status(), StatusCode::OK);
    let e4 = ok2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(e4, e3, "AWANFS_ETAG_MODE=write-unique must derive a fresh ETag on overwrite");
    let _ = child2.kill();
    let _ = child2.wait();
}

#[tokio::test]
async fn etag_mode_parse_derivation_and_twin_surfaces() {
    // 1. Parser accepts exact canonical values and fails closed on everything else.
    assert_eq!(EtagMode::default(), EtagMode::Md5);
    assert_eq!(EtagMode::parse("md5"), Some(EtagMode::Md5));
    assert_eq!(EtagMode::parse("write-unique"), Some(EtagMode::WriteUnique));
    assert_eq!(EtagMode::Md5.as_str(), "md5");
    assert_eq!(EtagMode::WriteUnique.as_str(), "write-unique");
    for bad in ["", "MD5", "WRITE-UNIQUE", "write_unique", "opaque", " md5", "md5 "] {
        assert_eq!(EtagMode::parse(bad), None, "must reject invalid mode {bad:?}");
    }

    // 2. Pure derivation is deterministic and sensitive to every single input field.
    let salt_a = [0x11u8; 16];
    let salt_b = [0x22u8; 16];
    let base = s3_server::derive_write_unique_etag(1, "k", 1, 100, 0xaa, 0xbb, &salt_a);
    assert_eq!(base, s3_server::derive_write_unique_etag(1, "k", 1, 100, 0xaa, 0xbb, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(2, "k", 1, 100, 0xaa, 0xbb, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(1, "k2", 1, 100, 0xaa, 0xbb, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(1, "k", 2, 100, 0xaa, 0xbb, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(1, "k", 1, 101, 0xaa, 0xbb, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(1, "k", 1, 100, 0xac, 0xbb, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(1, "k", 1, 100, 0xaa, 0xbc, &salt_a));
    assert_ne!(base, s3_server::derive_write_unique_etag(1, "k", 1, 100, 0xaa, 0xbb, &salt_b));

    // 3. Twin surfaces: PostObject, SSE-S3 (uses_opaque_etag() == false), and streamed multipart CopyObject.
    let dir = temp_dir("twin_surfaces");
    let _guard = DirGuard(dir.clone());
    let key_file = dir.join("sse-s3.key");
    std::fs::write(&key_file, "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mk = Arc::new(s3_server::sse::SseMasterKey::from_file(&key_file).expect("load SSE-S3 master key"));

    let mut st = S3ServiceState::with_data_dir(&dir);
    st.etag_mode = EtagMode::WriteUnique;
    st.sse_master_key = Some(mk);
    st.multipart.enforce_min_part_size.store(false, Ordering::SeqCst);
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.expect("start reactor");
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(client.put(format!("{url}/twin-bkt")).send().await.unwrap().status(), StatusCode::OK);

    // 3a. SSE-S3 single-part ABA (under md5 mode SSE-S3 returns plaintext MD5; write-unique closes ABA).
    let sse_body = b"sse-s3-identical-payload-A";
    let (_, _, sse_md5_hex, _) = compute_md5(sse_body);
    let s_e1 = client
        .put(format!("{url}/twin-bkt/s3enc"))
        .header("x-amz-server-side-encryption", "AES256")
        .body(sse_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(s_e1.status(), StatusCode::OK);
    let sse_e1 = s_e1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(sse_e1, format!("\"{sse_md5_hex}\""));
    let _ = client
        .put(format!("{url}/twin-bkt/s3enc"))
        .header("x-amz-server-side-encryption", "AES256")
        .body("intervening-B")
        .send()
        .await
        .unwrap();
    let s_e3 = client
        .put(format!("{url}/twin-bkt/s3enc"))
        .header("x-amz-server-side-encryption", "AES256")
        .body(sse_body.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(s_e3.status(), StatusCode::OK);
    let sse_e3 = s_e3.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(sse_e1, sse_e3, "SSE-S3 A -> B -> A must produce distinct ETags in write-unique mode");
    assert_eq!(
        client
            .put(format!("{url}/twin-bkt/s3enc"))
            .header("x-amz-server-side-encryption", "AES256")
            .header(IF_MATCH, &sse_e1)
            .body("stale-C")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PRECONDITION_FAILED
    );

    // 3b. PostObject form upload ABA.
    let post_body = |payload: &str| -> Vec<u8> {
        format!(
            "--b898\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\npost-obj\r\n\
             --b898\r\nContent-Disposition: form-data; name=\"success_action_status\"\r\n\r\n201\r\n\
             --b898\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\n{payload}\r\n\
             --b898--\r\n"
        )
        .into_bytes()
    };
    let p1_resp = client
        .post(format!("{url}/twin-bkt"))
        .header("content-type", "multipart/form-data; boundary=b898")
        .body(post_body("post-A"))
        .send()
        .await
        .unwrap();
    assert_eq!(p1_resp.status(), StatusCode::CREATED);
    let p1_etag = p1_resp.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    let p1_xml = p1_resp.text().await.unwrap();
    assert_eq!(unescape_xml_quotes(&extract_xml_tag(&p1_xml, "ETag").unwrap()), p1_etag);

    let _ = client
        .post(format!("{url}/twin-bkt"))
        .header("content-type", "multipart/form-data; boundary=b898")
        .body(post_body("post-B"))
        .send()
        .await
        .unwrap();

    let p3_resp = client
        .post(format!("{url}/twin-bkt"))
        .header("content-type", "multipart/form-data; boundary=b898")
        .body(post_body("post-A"))
        .send()
        .await
        .unwrap();
    assert_eq!(p3_resp.status(), StatusCode::CREATED);
    let p3_etag = p3_resp.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(p1_etag, p3_etag, "PostObject A -> B -> A must produce distinct ETags");
    assert_eq!(
        client
            .put(format!("{url}/twin-bkt/post-obj"))
            .header(IF_MATCH, &p1_etag)
            .body("stale-post-cas")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PRECONDITION_FAILED
    );

    // 3c. Streamed CopyObject (> 4 MiB) of a multipart source must NOT overwrite write-unique ETag with plain MD5!
    let big_p1 = vec![b'P'; 2 * 1024 * 1024 + 4096];
    let big_p2 = vec![b'Q'; 2 * 1024 * 1024 + 4096];
    let mut full_plain = Vec::with_capacity(big_p1.len() + big_p2.len());
    full_plain.extend_from_slice(&big_p1);
    full_plain.extend_from_slice(&big_p2);
    let (_, _, full_plain_md5, _) = compute_md5(&full_plain);
    let (_, mp_src_etag) = run_two_part_upload(&client, &url, "twin-bkt", "big-mp-src", &big_p1, &big_p2).await;
    assert_quoted_multipart_etag(&mp_src_etag, 2);

    let mcp1 = client
        .put(format!("{url}/twin-bkt/big-mp-dst"))
        .header("x-amz-copy-source", "/twin-bkt/big-mp-src")
        .send()
        .await
        .unwrap();
    assert_eq!(mcp1.status(), StatusCode::OK);
    let mcp1_etag = mcp1.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_quoted_32_hex(&mcp1_etag);
    assert_ne!(mcp1_etag, format!("\"{full_plain_md5}\""), "streamed multipart CopyObject must not leak plain MD5");

    let mcp2 = client
        .put(format!("{url}/twin-bkt/big-mp-dst"))
        .header("x-amz-copy-source", "/twin-bkt/big-mp-src")
        .send()
        .await
        .unwrap();
    assert_eq!(mcp2.status(), StatusCode::OK);
    let mcp2_etag = mcp2.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
    assert_ne!(mcp1_etag, mcp2_etag, "repeated streamed multipart CopyObject must produce distinct ETags");
    assert_all_read_surfaces_match(&client, &url, "twin-bkt", "big-mp-dst", &mcp2_etag).await;

    let _ = handle.shutdown_gracefully(Duration::from_secs(5)).await;
}

