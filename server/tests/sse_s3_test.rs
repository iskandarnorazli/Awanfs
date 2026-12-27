//! #121 PR 2/3: Server-Side Encryption with S3-Managed Keys (SSE-S3) and Bucket Default Encryption.

use md5::{Digest, Md5};
use reqwest::StatusCode;
use s3_server::bucket_config::{base64_encode, ConfigKind};
use s3_server::iam::ReloadingIam;
use s3_server::meta_index::{unpack_flags, FLAG_COMPRESSED};
use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig};
use s3_server::attrs::TAG_SSE;
use s3_server::sse::{
    authorize_read_sse, decrypt_full, parse_bucket_encryption_xml, SseAttr, SseKmsStore, SseMasterKey, HDR_SSE,
    HDR_SSE_C_ALGO, HDR_SSE_C_KEY, HDR_SSE_C_KEY_MD5, SSE_S3_ATTR_LEN,
};
use s3_server::{
    compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
    ServerHandle, SigV4KeyCache, STREAM_PUT_MIN,
};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const KEY_C_B64: &str = "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=";
const MD5_C_B64: &str = "DWygnHRtgiJ77HCm+1rvHw==";

fn test_master_key() -> SseMasterKey {
    SseMasterKey::from_raw([0x17u8; 32])
}

fn other_master_key() -> SseMasterKey {
    SseMasterKey::from_raw([0x9Eu8; 32])
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_sses3_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn spawn_with_master(dir: &Path, master: Option<SseMasterKey>) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let mut inner = S3ServiceState::try_with_data_dir(dir).unwrap();
    inner.sse_master_key = master.map(Arc::new);
    let st = Arc::new(inner);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = ReactorConfig {
        allow_ssec_over_http: true,
        ..Default::default()
    };
    let h = start_s3_reactor_with_config(addr, Arc::clone(&st), cfg).await.unwrap();
    (format!("http://{}", h.local_addr), h, st)
}

/// A server with a master key and an SSE-KMS keys file holding `kms_key_ids` (#614: an aws:kms
/// bucket default is accepted only when its key is loaded).
async fn spawn_with_master_and_kms(
    dir: &Path,
    master: Option<SseMasterKey>,
    kms_key_ids: &[&str],
) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let mut inner = S3ServiceState::try_with_data_dir(dir).unwrap();
    inner.sse_master_key = master.map(Arc::new);
    let mut m = std::collections::BTreeMap::new();
    for (i, id) in kms_key_ids.iter().enumerate() {
        m.insert(id.to_string(), SseMasterKey::from_raw([0x50u8 + i as u8; 32]));
    }
    inner.sse_kms_store = Some(Arc::new(SseKmsStore::from_map(m)));
    let st = Arc::new(inner);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = ReactorConfig {
        allow_ssec_over_http: true,
        ..Default::default()
    };
    let h = start_s3_reactor_with_config(addr, Arc::clone(&st), cfg).await.unwrap();
    (format!("http://{}", h.local_addr), h, st)
}

async fn spawn_compressed_with_master(dir: &Path, master: Option<SseMasterKey>) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let cfg = dir.join("awanfs.toml");
    std::fs::write(&cfg, "[[buckets]]\nname = \"comp-sses3\"\ncompression = \"zstd\"\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let iam = ReloadingIam::open(&cfg).unwrap();
    let mut inner = S3ServiceState::try_with_data_dir(dir).unwrap();
    inner.sse_master_key = master.map(Arc::new);
    let st = Arc::new(inner);
    *st.iam.write() = Some(iam);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let rcfg = ReactorConfig {
        allow_ssec_over_http: true,
        ..Default::default()
    };
    let h = start_s3_reactor_with_config(addr, Arc::clone(&st), rcfg).await.unwrap();
    (format!("http://{}", h.local_addr), h, st)
}

fn with_ssec(req: reqwest::RequestBuilder, key_b64: &str, md5_b64: &str) -> reqwest::RequestBuilder {
    req.header(HDR_SSE_C_ALGO, "AES256")
        .header(HDR_SSE_C_KEY, key_b64)
        .header(HDR_SSE_C_KEY_MD5, md5_b64)
}

fn with_copy_ssec(req: reqwest::RequestBuilder, key_b64: &str, md5_b64: &str) -> reqwest::RequestBuilder {
    req.header("x-amz-copy-source-server-side-encryption-customer-algorithm", "AES256")
        .header("x-amz-copy-source-server-side-encryption-customer-key", key_b64)
        .header("x-amz-copy-source-server-side-encryption-customer-key-md5", md5_b64)
}

fn sse_s3_xml() -> &'static str {
    r#"<ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#
}

fn sse_kms_xml(key_id: &str) -> String {
    format!(
        r#"<ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>{}</KMSMasterKeyID></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>"#,
        key_id
    )
}

fn md5_hex(data: &[u8]) -> String {
    let digest: [u8; 16] = Md5::digest(data).into();
    digest.iter().map(|b| format!("{:02x}", b)).collect()
}

fn pseudo_bytes(len: usize, mut seed: u64) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect()
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else { return };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_files(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let s = xml.find(&open)? + open.len();
    let e = xml[s..].find(&close)?;
    Some(xml[s..s + e].trim().to_string())
}

fn ymd_hms(secs: u64) -> (String, String) {
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as u32;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    (format!("{:04}{:02}{:02}", y, mo, d), format!("{:02}{:02}{:02}", h, m, s))
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let k = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    ring::hmac::sign(&k, data).as_ref().to_vec()
}

#[tokio::test]
async fn sse_s3_without_master_key_returns_501_and_never_stores_plaintext() {
    let dir = temp_dir("nokey501");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_master(&dir, None).await;
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/bkt-501", base)).send().await.unwrap().status(), StatusCode::OK);
    let marker = b"PLAIN_TEXT_MUST_NEVER_BE_STORED_WITHOUT_MASTER_KEY";

    // Explicit SSE-S3 PutObject -> 501 NotImplemented, nothing stored.
    let put = c
        .put(format!("{}/bkt-501/explicit", base))
        .header(HDR_SSE, "AES256")
        .body(&marker[..])
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::NOT_IMPLEMENTED);
    assert!(put.text().await.unwrap().contains("NotImplemented"));
    assert_eq!(c.get(format!("{}/bkt-501/explicit", base)).send().await.unwrap().status(), StatusCode::NOT_FOUND);

    // PutBucketEncryption AES256 with no master key -> 400 InvalidArgument, nothing stored (#614,
    // owner decision: refuse the default rather than fail every later PUT).
    let pbe = c.put(format!("{}/bkt-501?encryption", base)).body(sse_s3_xml()).send().await.unwrap();
    assert_eq!(pbe.status(), StatusCode::BAD_REQUEST);
    assert!(pbe.text().await.unwrap().contains("<Code>InvalidArgument</Code>"));
    let g = c.get(format!("{}/bkt-501?encryption", base)).send().await.unwrap();
    assert_eq!(g.status(), StatusCode::NOT_FOUND);
    assert!(g.text().await.unwrap().contains("ServerSideEncryptionConfigurationNotFoundError"));

    // A default stored while a master key was loaded, served after a restart without it: a plain
    // PutObject -> 501 NotImplemented, nothing stored. Set directly, as the API now refuses it.
    {
        let b_id = st.engine.read().lookup_bucket("bkt-501").unwrap();
        st.bucket_configs
            .lock()
            .put_config(b_id, ConfigKind::Encryption, sse_s3_xml().as_bytes())
            .unwrap();
    }
    let def_put = c.put(format!("{}/bkt-501/default", base)).body(&marker[..]).send().await.unwrap();
    assert_eq!(def_put.status(), StatusCode::NOT_IMPLEMENTED);
    assert_eq!(c.get(format!("{}/bkt-501/default", base)).send().await.unwrap().status(), StatusCode::NOT_FOUND);

    // CreateMultipartUpload under default AES256 -> 501 NotImplemented.
    let mpu = c.post(format!("{}/bkt-501/mpu?uploads", base)).send().await.unwrap();
    assert_eq!(mpu.status(), StatusCode::NOT_IMPLEMENTED);

    // CopyObject to explicit AES256 -> 501 NotImplemented.
    assert_eq!(c.put(format!("{}/bkt-plain", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/bkt-plain/src", base)).body("plain-src").send().await.unwrap().status(), StatusCode::OK);
    let cp = c
        .put(format!("{}/bkt-plain/dst", base))
        .header("x-amz-copy-source", "/bkt-plain/src")
        .header(HDR_SSE, "AES256")
        .send()
        .await
        .unwrap();
    assert_eq!(cp.status(), StatusCode::NOT_IMPLEMENTED);
    assert_eq!(c.get(format!("{}/bkt-plain/dst", base)).send().await.unwrap().status(), StatusCode::NOT_FOUND);

    let mut files = Vec::new();
    collect_files(&dir, &mut files);
    for f in files {
        let raw = std::fs::read(&f).unwrap_or_default();
        assert!(!raw.windows(marker.len()).any(|w| w == marker), "plaintext leaked into {:?}", f);
    }

    h.shutdown();
}

// covers: PutBucketEncryption
// covers: GetBucketEncryption
// covers: DeleteBucketEncryption
#[tokio::test]
async fn bucket_encryption_put_get_delete_validation_and_restart() {
    let dir = temp_dir("bkt_enc");
    let _g = DirGuard(dir.clone());
    let c = reqwest::Client::new();

    {
        // The keys file holds kms-key-1 so the aws:kms round trip below is a default this server can apply (#614).
        let (base, h, _st) = spawn_with_master_and_kms(&dir, Some(test_master_key()), &["kms-key-1"]).await;
        assert_eq!(c.put(format!("{}/enc-cfg", base)).send().await.unwrap().status(), StatusCode::OK);

        // Initial GET returns 404 ServerSideEncryptionConfigurationNotFoundError.
        let g0 = c.get(format!("{}/enc-cfg?encryption", base)).send().await.unwrap();
        assert_eq!(g0.status(), StatusCode::NOT_FOUND);
        assert!(g0.text().await.unwrap().contains("ServerSideEncryptionConfigurationNotFoundError"));

        // DELETE when absent is idempotent 204.
        assert_eq!(c.delete(format!("{}/enc-cfg?encryption", base)).send().await.unwrap().status(), StatusCode::NO_CONTENT);

        // Invalid configurations -> 400 MalformedXML / InvalidArgument.
        let invalid_docs = [
            "",
            "<WrongRoot/>",
            "<ServerSideEncryptionConfiguration/>",
            "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES128</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
            "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm><KMSMasterKeyID>k1</KMSMasterKeyID></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
            "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>maybe</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>",
            "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
            "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration><ServerSideEncryptionConfiguration/>",
        ];
        for (i, xml) in invalid_docs.iter().enumerate() {
            let r = c.put(format!("{}/enc-cfg?encryption", base)).body(*xml).send().await.unwrap();
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "invalid doc #{}", i);
        }

        // PUT aws:kms bucket encryption, verify GET canonical round-trip.
        let kms_xml = sse_kms_xml("kms-key-1");
        assert_eq!(c.put(format!("{}/enc-cfg?encryption", base)).body(kms_xml).send().await.unwrap().status(), StatusCode::OK);
        let g_kms = c.get(format!("{}/enc-cfg?encryption", base)).send().await.unwrap();
        assert_eq!(g_kms.status(), StatusCode::OK);
        let parsed_kms = parse_bucket_encryption_xml(&g_kms.text().await.unwrap()).unwrap();
        assert_eq!(parsed_kms.bucket_key_enabled, Some(true));

        // Overwrite with AES256, then restart and confirm persisted.
        assert_eq!(c.put(format!("{}/enc-cfg?encryption", base)).body(sse_s3_xml()).send().await.unwrap().status(), StatusCode::OK);
        h.shutdown();
    }

    let (base2, h2, _st2) = spawn_with_master(&dir, Some(test_master_key())).await;
    let g2 = c.get(format!("{}/enc-cfg?encryption", base2)).send().await.unwrap();
    assert_eq!(g2.status(), StatusCode::OK);
    let body2 = g2.text().await.unwrap();
    assert!(body2.contains("<SSEAlgorithm>AES256</SSEAlgorithm>"), "got {}", body2);

    assert_eq!(c.delete(format!("{}/enc-cfg?encryption", base2)).send().await.unwrap().status(), StatusCode::NO_CONTENT);
    let g3 = c.get(format!("{}/enc-cfg?encryption", base2)).send().await.unwrap();
    assert_eq!(g3.status(), StatusCode::NOT_FOUND);
    assert!(g3.text().await.unwrap().contains("ServerSideEncryptionConfigurationNotFoundError"));
    h2.shutdown();
}

#[tokio::test]
async fn sse_s3_explicit_and_default_single_part_roundtrip_etag_and_ranges() {
    let dir = temp_dir("single");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_master(&dir, Some(test_master_key())).await;
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/bkt-s3", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/bkt-def", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/bkt-def?encryption", base)).body(sse_s3_xml()).send().await.unwrap().status(), StatusCode::OK);

    let sizes: &[usize] = &[0, 1, 1024, 64 * 1024, 64 * 1024 + 1, 1024 * 1024, (STREAM_PUT_MIN as usize) + 65_539];
    for (idx, &sz) in sizes.iter().enumerate() {
        let data = pseudo_bytes(sz, (idx as u64) + 11);
        let want_etag = format!("\"{}\"", md5_hex(&data));

        // Explicit AES256
        let u_exp = format!("{}/bkt-s3/obj_{}", base, sz);
        let put_exp = c
            .put(&u_exp)
            .header(HDR_SSE, "AES256")
            .header("content-length", sz.to_string())
            .body(data.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put_exp.status(), StatusCode::OK);
        assert_eq!(put_exp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
        assert_eq!(put_exp.headers().get("etag").unwrap().to_str().unwrap(), want_etag);

        let get_exp = c.get(&u_exp).send().await.unwrap();
        assert_eq!(get_exp.status(), StatusCode::OK);
        assert_eq!(get_exp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
        assert_eq!(get_exp.headers().get("etag").unwrap().to_str().unwrap(), want_etag);
        assert_eq!(get_exp.headers().get("content-length").unwrap().to_str().unwrap(), sz.to_string());
        assert_eq!(get_exp.bytes().await.unwrap().as_ref(), data.as_slice());

        // Bucket default AES256
        let u_def = format!("{}/bkt-def/obj_{}", base, sz);
        let put_def = c
            .put(&u_def)
            .header("content-length", sz.to_string())
            .body(data.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put_def.status(), StatusCode::OK);
        assert_eq!(put_def.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
        assert_eq!(put_def.headers().get("etag").unwrap().to_str().unwrap(), want_etag);

        let head_def = c.head(&u_def).send().await.unwrap();
        assert_eq!(head_def.status(), StatusCode::OK);
        assert_eq!(head_def.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
        assert_eq!(head_def.headers().get("content-length").unwrap().to_str().unwrap(), sz.to_string());
        assert_eq!(head_def.headers().get("etag").unwrap().to_str().unwrap(), want_etag);

        // Sending x-amz-server-side-encryption: AES256 on HEAD/GET -> 400 InvalidArgument.
        assert_eq!(c.head(&u_def).header(HDR_SSE, "AES256").send().await.unwrap().status(), StatusCode::BAD_REQUEST);
        assert_eq!(with_ssec(c.get(&u_def), KEY_C_B64, MD5_C_B64).send().await.unwrap().status(), StatusCode::BAD_REQUEST);
    }

    // Range GET across chunk boundary on streamed 5 MiB SSE-S3 object
    let big_sz = (STREAM_PUT_MIN as usize) + 65_539;
    let big_data = pseudo_bytes(big_sz, 6 + 11);
    let snap = st.work.snapshot();
    let rg = c
        .get(format!("{}/bkt-s3/obj_{}", base, big_sz))
        .header("Range", "bytes=65530-131080")
        .send()
        .await
        .unwrap();
    assert_eq!(rg.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(rg.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(rg.bytes().await.unwrap().as_ref(), &big_data[65530..=131080]);
    let delta = st.work.snapshot().since(&snap);
    // At most 4 chunk reads, plus one positioned read of the needle's first sector for its
    // attributes (#612: the volume is no longer mapped, so that read is counted).
    assert!(delta.disk_reads <= 5, "streamed SSE-S3 range GET read too many chunks: {}", delta.disk_reads);

    // Decision 121-B Option A: never cache plaintext in payload_cache.
    assert_eq!(st.payload_cache.len(), 0);
    h.shutdown();
}

#[tokio::test]
async fn sse_s3_plaintext_never_on_disk_or_logs_and_wrong_master_key_refused() {
    let dir = temp_dir("secrecy");
    let _g = DirGuard(dir.clone());
    let log_file = dir.join("access.log");
    let secret = b"TOP_SECRET_SSES3_PLAINTEXT_MARKER_7890_".repeat(250);

    {
        let mut inner = S3ServiceState::try_with_data_dir(&dir).unwrap();
        inner.sse_master_key = Some(Arc::new(test_master_key()));
        let cfg = dir.join("awanfs.toml");
        std::fs::write(&cfg, "[[buckets]]\nname = \"comp-sses3\"\ncompression = \"zstd\"\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        *inner.iam.write() = Some(ReloadingIam::open(&cfg).unwrap());
        let lf = Mutex::new(std::fs::File::create(&log_file).unwrap());
        *inner.access_log.write() = Some(s3_server::request_log::bounded_sink(64, Arc::clone(&inner.log_lines_dropped), move |line| {
            use std::io::Write;
            let _ = writeln!(lf.lock().unwrap(), "{}", line);
        }));
        let st = Arc::new(inner);
        st.set_volume_span(512 * 1024);
        let h = start_s3_reactor_with_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&st), ReactorConfig { allow_ssec_over_http: true, ..Default::default() }).await.unwrap();
        let base = format!("http://{}", h.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(c.put(format!("{}/comp-sses3", base)).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            c.put(format!("{}/comp-sses3/sec", base)).header(HDR_SSE, "AES256").body(secret.clone()).send().await.unwrap().status(),
            StatusCode::OK
        );

        let b_id = st.engine.read().lookup_bucket("comp-sses3").unwrap();
        let meta = st.engine.read().get_object(b_id, b"sec").unwrap();
        assert_eq!(unpack_flags(meta.bucket_flags) & FLAG_COMPRESSED, 0, "SSE-S3 must skip zstd compression");
        assert_eq!(meta.size, secret.len() as u64);

        // Roll volumes and compact
        let filler = pseudo_bytes(350 * 1024, 33);
        assert_eq!(c.put(format!("{}/comp-sses3/f", base)).body(filler.clone()).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(c.put(format!("{}/comp-sses3/f", base)).body(filler).send().await.unwrap().status(), StatusCode::OK);
        let report = st.perform_online_compaction().await.unwrap();
        assert!(report.live_needles_copied >= 1);
        h.shutdown();
    }

    // No marker byte sequence anywhere in data_dir or access log.
    let needle = b"TOP_SECRET_SSES3_PLAINTEXT_MARKER";
    let mut files = Vec::new();
    collect_files(&dir, &mut files);
    for f in files {
        let raw = std::fs::read(&f).unwrap_or_default();
        assert!(!raw.windows(needle.len()).any(|w| w == needle), "plaintext marker found in {:?}", f);
    }

    let c = reqwest::Client::new();
    // Restart with SAME master key -> succeeds and preserves logical size.
    {
        let (base, h, _st) = spawn_compressed_with_master(&dir, Some(test_master_key())).await;
        let list_xml = c.get(format!("{}/comp-sses3?list-type=2&prefix=sec", base)).send().await.unwrap().text().await.unwrap();
        assert_eq!(extract_tag(&list_xml, "Size").as_deref(), Some(secret.len().to_string().as_str()));
        let get = c.get(format!("{}/comp-sses3/sec", base)).send().await.unwrap();
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(get.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
        assert_eq!(get.bytes().await.unwrap().as_ref(), secret.as_slice());
        h.shutdown();
    }

    // Restart with WRONG master key -> fails (500), never returns wrong plaintext.
    {
        let (base, h, _st) = spawn_compressed_with_master(&dir, Some(other_master_key())).await;
        let bad = c.get(format!("{}/comp-sses3/sec", base)).send().await.unwrap();
        assert_eq!(bad.status(), StatusCode::INTERNAL_SERVER_ERROR);
        h.shutdown();
    }

    // Restart with NO master key -> fails (500).
    {
        let (base, h, _st) = spawn_compressed_with_master(&dir, None).await;
        let bad = c.get(format!("{}/comp-sses3/sec", base)).send().await.unwrap();
        assert_eq!(bad.status(), StatusCode::INTERNAL_SERVER_ERROR);
        h.shutdown();
    }
}

#[tokio::test]
async fn sse_s3_multipart_explicit_default_and_fsm_refusals() {
    let dir = temp_dir("mpu");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_master(&dir, Some(test_master_key())).await;
    st.multipart.enforce_min_part_size.store(false, std::sync::atomic::Ordering::SeqCst);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/mpu-s3", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/mpu-s3?encryption", base)).body(sse_s3_xml()).send().await.unwrap().status(), StatusCode::OK);

    let init = c.post(format!("{}/mpu-s3/obj?uploads", base)).send().await.unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    assert_eq!(init.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    let uid = extract_tag(&init.text().await.unwrap(), "UploadId").unwrap();

    let p1 = pseudo_bytes(130 * 1024, 71);
    let p2 = pseudo_bytes(50_000, 72);

    // Sending SSE-C headers on an SSE-S3 multipart upload -> 400 FSM refusal.
    let bad_p1 = with_ssec(c.put(format!("{}/mpu-s3/obj?partNumber=1&uploadId={}", base, uid)), KEY_C_B64, MD5_C_B64)
        .body(p1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_p1.status(), StatusCode::BAD_REQUEST);

    // Normal UploadPart (no SSE headers needed) inherits upload's SSE-S3 DEK.
    let r1 = c.put(format!("{}/mpu-s3/obj?partNumber=1&uploadId={}", base, uid)).body(p1.clone()).send().await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    let etag1 = r1.headers().get("etag").unwrap().to_str().unwrap().to_string();
    assert_eq!(etag1, format!("\"{}\"", md5_hex(&p1)));

    let r2 = c.put(format!("{}/mpu-s3/obj?partNumber=2&uploadId={}", base, uid)).body(p2.clone()).send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let etag2 = r2.headers().get("etag").unwrap().to_str().unwrap().to_string();
    assert_eq!(etag2, format!("\"{}\"", md5_hex(&p2)));

    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        etag1, etag2
    );
    // Repeating matching x-amz-server-side-encryption: AES256 on an SSE-S3 part succeeds (minio-go),
    // while mismatched mode (aws:kms) or AES256 on an unencrypted upload fails closed with 400.
    let repeat_r1 = c
        .put(format!("{}/mpu-s3/obj?partNumber=1&uploadId={}", base, uid))
        .header(HDR_SSE, "AES256")
        .body(p1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(repeat_r1.status(), StatusCode::OK);
    assert_eq!(repeat_r1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");

    assert_eq!(
        c.put(format!("{}/mpu-s3/obj?partNumber=1&uploadId={}", base, uid))
            .header(HDR_SSE, "aws:kms")
            .body(vec![0u8; 64])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    assert_eq!(c.put(format!("{}/mpu-plain", base)).send().await.unwrap().status(), StatusCode::OK);
    let plain_init = c.post(format!("{}/mpu-plain/plain?uploads", base)).send().await.unwrap();
    assert_eq!(plain_init.status(), StatusCode::OK);
    let plain_uid = extract_tag(&plain_init.text().await.unwrap(), "UploadId").unwrap();
    assert_eq!(
        c.put(format!("{}/mpu-plain/plain?partNumber=1&uploadId={}", base, plain_uid))
            .header(HDR_SSE, "AES256")
            .body(vec![0u8; 64])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(c.delete(format!("{}/mpu-plain/plain?uploadId={}", base, plain_uid)).send().await.unwrap().status(), StatusCode::NO_CONTENT);
    // Complete with mismatched SSE-C headers -> 400 FSM refusal.
    assert_eq!(
        with_ssec(c.post(format!("{}/mpu-s3/obj?uploadId={}", base, uid)), KEY_C_B64, MD5_C_B64)
            .body(complete_xml.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    let comp = c.post(format!("{}/mpu-s3/obj?uploadId={}", base, uid)).body(complete_xml).send().await.unwrap();
    assert_eq!(comp.status(), StatusCode::OK);
    assert_eq!(comp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");

    // GetObject full, range across parts, partNumber=1, and HeadObject.
    let mut full = p1.clone();
    full.extend_from_slice(&p2);
    let get = c.get(format!("{}/mpu-s3/obj", base)).send().await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(get.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(get.bytes().await.unwrap().as_ref(), full.as_slice());

    let span = c.get(format!("{}/mpu-s3/obj", base)).header("Range", format!("bytes={}-{}", p1.len() - 10, p1.len() + 19)).send().await.unwrap();
    assert_eq!(span.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(span.bytes().await.unwrap().as_ref(), &full[(p1.len() - 10)..=(p1.len() + 19)]);

    let gp1 = c.get(format!("{}/mpu-s3/obj?partNumber=1", base)).send().await.unwrap();
    assert_eq!(gp1.status(), StatusCode::OK);
    assert_eq!(gp1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(gp1.bytes().await.unwrap().as_ref(), p1.as_slice());

    assert_eq!(st.payload_cache.len(), 0);
    h.shutdown();
}

#[tokio::test]
async fn sse_s3_copy_and_upload_part_copy_matrix_including_streamed_and_self_copy() {
    let dir = temp_dir("copy");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_master(&dir, Some(test_master_key())).await;
    st.multipart.enforce_min_part_size.store(false, std::sync::atomic::Ordering::SeqCst);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/cp-s3", base)).send().await.unwrap().status(), StatusCode::OK);
    let small = pseudo_bytes(80_000, 81);
    let big = pseudo_bytes((STREAM_PUT_MIN as usize) + 70_000, 82);

    // Sources: plain, sse-s3, sse-c
    assert_eq!(c.put(format!("{}/cp-s3/src-plain", base)).body(small.clone()).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/cp-s3/src-s3", base)).header(HDR_SSE, "AES256").body(small.clone()).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(with_ssec(c.put(format!("{}/cp-s3/src-c", base)), KEY_C_B64, MD5_C_B64).body(small.clone()).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/cp-s3/big-s3", base)).header(HDR_SSE, "AES256").body(big.clone()).send().await.unwrap().status(), StatusCode::OK);

    // 1. plain -> sse-s3
    let cp1 = c.put(format!("{}/cp-s3/p2s3", base)).header("x-amz-copy-source", "/cp-s3/src-plain").header(HDR_SSE, "AES256").send().await.unwrap();
    assert_eq!(cp1.status(), StatusCode::OK);
    assert_eq!(cp1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    let g1 = c.get(format!("{}/cp-s3/p2s3", base)).send().await.unwrap();
    assert_eq!(g1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(g1.bytes().await.unwrap().as_ref(), small.as_slice());

    // 2. sse-s3 -> unencrypted self-copy & key rename
    let cp2 = c.put(format!("{}/cp-s3/src-s3", base)).header("x-amz-copy-source", "/cp-s3/src-s3").send().await.unwrap();
    assert_eq!(cp2.status(), StatusCode::OK);
    assert!(cp2.headers().get(HDR_SSE).is_none());
    let g2 = c.get(format!("{}/cp-s3/src-s3", base)).send().await.unwrap();
    assert!(g2.headers().get(HDR_SSE).is_none());
    assert_eq!(g2.bytes().await.unwrap().as_ref(), small.as_slice());

    // 3. sse-s3 self-copy re-encryption (streamed >4 MiB): big-s3 -> big-s3 with AES256
    let cp3 = c.put(format!("{}/cp-s3/big-s3", base)).header("x-amz-copy-source", "/cp-s3/big-s3").header(HDR_SSE, "AES256").send().await.unwrap();
    assert_eq!(cp3.status(), StatusCode::OK);
    assert_eq!(cp3.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    let g3 = c.get(format!("{}/cp-s3/big-s3", base)).send().await.unwrap();
    assert_eq!(g3.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(g3.bytes().await.unwrap().as_ref(), big.as_slice());

    // 4. sse-c -> sse-s3
    let cp4 = with_copy_ssec(c.put(format!("{}/cp-s3/c2s3", base)), KEY_C_B64, MD5_C_B64)
        .header("x-amz-copy-source", "/cp-s3/src-c")
        .header(HDR_SSE, "AES256")
        .send()
        .await
        .unwrap();
    assert_eq!(cp4.status(), StatusCode::OK);
    assert_eq!(cp4.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(c.get(format!("{}/cp-s3/c2s3", base)).send().await.unwrap().bytes().await.unwrap().as_ref(), small.as_slice());

    // 5. UploadPartCopy into SSE-S3 multipart upload from unencrypted big object
    let init = c.post(format!("{}/cp-s3/upc-s3?uploads", base)).header(HDR_SSE, "AES256").send().await.unwrap();
    let uid = extract_tag(&init.text().await.unwrap(), "UploadId").unwrap();
    let p1 = c
        .put(format!("{}/cp-s3/upc-s3?partNumber=1&uploadId={}", base, uid))
        .header("x-amz-copy-source", "/cp-s3/big-s3")
        .header("x-amz-copy-source-range", "bytes=1000-70999")
        .send()
        .await
        .unwrap();
    assert_eq!(p1.status(), StatusCode::OK);
    assert_eq!(p1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    let et1 = p1.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let comp = c
        .post(format!("{}/cp-s3/upc-s3?uploadId={}", base, uid))
        .body(format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>", et1))
        .send()
        .await
        .unwrap();
    assert_eq!(comp.status(), StatusCode::OK);
    assert_eq!(comp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    let g_upc = c.get(format!("{}/cp-s3/upc-s3", base)).send().await.unwrap();
    assert_eq!(g_upc.bytes().await.unwrap().as_ref(), &big[1000..=70999]);

    h.shutdown();
}

#[tokio::test]
async fn test_sse_s3_default_post_object_authenticated_request() {
    let dir = temp_dir("post_s3");
    let _g = DirGuard(dir.clone());
    let ak = "AKIAPOSTSSES3EXAMPLE";
    let sk = "secretkey-post-sses3-00000000000000000000";
    let mut inner = S3ServiceState::try_with_data_dir(&dir).unwrap();
    inner.auth = AuthConfig {
        credentials: Some((ak.into(), sk.into())),
        allow_anonymous: false,
    };
    inner.sse_master_key = Some(Arc::new(test_master_key()));
    let h = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::new(inner)).await.unwrap();
    let host = h.local_addr.to_string();
    let c = reqwest::Client::new();

    let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let (d, t) = ymd_hms(now_secs);
    let date = format!("{}T{}Z", d, t);
    let scope = format!("{}/us-east-1/s3/aws4_request", &date[..8]);
    let empty_hash = sha256_hex(b"");

    let sign_req = |method: &str, path: &str, query: &str, body_hash: &str| -> String {
        let canon = format!(
            "{}\n{}\n{}\nhost:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n\nhost;x-amz-content-sha256;x-amz-date\n{}",
            method, path, query, host, body_hash, date, body_hash
        );
        let sts = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", date, scope, sha256_hex(canon.as_bytes()));
        let sig = compute_sigv4_signature(&SigV4KeyCache::new(), sk, &date[..8], "us-east-1", "s3", &sts);
        format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders=host;x-amz-content-sha256;x-amz-date,Signature={}", ak, scope, sig)
    };

    assert_eq!(
        c.put(format!("http://{}/post-s3", host))
            .header("x-amz-date", &date)
            .header("x-amz-content-sha256", &empty_hash)
            .header("authorization", sign_req("PUT", "/post-s3", "", &empty_hash))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let enc_xml = sse_s3_xml();
    let enc_hash = sha256_hex(enc_xml.as_bytes());
    assert_eq!(
        c.put(format!("http://{}/post-s3?encryption", host))
            .header("x-amz-date", &date)
            .header("x-amz-content-sha256", &enc_hash)
            .header("authorization", sign_req("PUT", "/post-s3", "encryption=", &enc_hash))
            .body(enc_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let (ed, et) = ymd_hms(now_secs + 6000);
    let exp = format!("{}-{}-{}T{}:{}:{}Z", &ed[0..4], &ed[4..6], &ed[6..8], &et[0..2], &et[2..4], &et[4..6]);
    let cred = format!("{}/{}", ak, scope);
    let policy_json = format!(
        r#"{{"expiration":"{}","conditions":[{{"bucket":"post-s3"}},["starts-with","$key","foo"],{{"acl":"private"}},["starts-with","$Content-Type","text/plain"],{{"x-amz-algorithm":"AWS4-HMAC-SHA256"}},{{"x-amz-credential":"{}"}},{{"x-amz-date":"{}"}},["content-length-range",0,1024]]}}"#,
        exp, cred, date
    );
    let policy_b64 = base64_encode(policy_json.as_bytes());
    let k1 = hmac_sha256(format!("AWS4{}", sk).as_bytes(), &date.as_bytes()[..8]);
    let k2 = hmac_sha256(&k1, b"us-east-1");
    let k3 = hmac_sha256(&k2, b"s3");
    let skey = hmac_sha256(&k3, b"aws4_request");
    let form_sig: String = hmac_sha256(&skey, policy_b64.as_bytes()).iter().map(|b| format!("{:02x}", b)).collect();

    let boundary = "sses3postboundary";
    let mut body = Vec::new();
    for (k, v) in [
        ("key", "foo.txt"),
        ("acl", "private"),
        ("Content-Type", "text/plain"),
        ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
        ("x-amz-credential", cred.as_str()),
        ("x-amz-date", date.as_str()),
        ("policy", policy_b64.as_str()),
        ("x-amz-signature", form_sig.as_str()),
    ] {
        body.extend_from_slice(format!("--{}\r\nContent-Disposition: form-data; name=\"{}\"\r\n\r\n{}\r\n", boundary, k, v).as_bytes());
    }
    body.extend_from_slice(format!("--{}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"bar\"\r\n\r\nbar\r\n--{}--\r\n", boundary, boundary).as_bytes());

    let post_res = c
        .post(format!("http://{}/post-s3", host))
        .header("content-type", format!("multipart/form-data; boundary={}", boundary))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(post_res.status(), StatusCode::NO_CONTENT);

    let get_res = c
        .get(format!("http://{}/post-s3/foo.txt", host))
        .header("x-amz-date", &date)
        .header("x-amz-content-sha256", &empty_hash)
        .header("authorization", sign_req("GET", "/post-s3/foo.txt", "", &empty_hash))
        .send()
        .await
        .unwrap();
    assert_eq!(get_res.status(), StatusCode::OK);
    assert_eq!(get_res.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(get_res.text().await.unwrap(), "bar");

    let _ = (SseAttr::plaintext_size_from_raw, SSE_S3_ATTR_LEN);
    h.shutdown();
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_awanfs_cli(dir: &Path, args: &[&str]) -> (ChildGuard, u16, Vec<String>) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    cmd.args(["--port", "0", "--listen", "127.0.0.1", "--allow-anonymous", "--data-dir"])
        .arg(dir)
        .args(args)
        .env("AWANFS_LOG", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = ChildGuard(cmd.spawn().expect("spawn awanfs"));
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut lines = Vec::new();
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            let done = line.strip_prefix("S3 Storage Server listening on ").and_then(|rest| {
                let addr_part = rest.split_whitespace().next()?;
                let (_, port_s) = addr_part.rsplit_once(':')?;
                port_s.parse::<u16>().ok()
            });
            lines.push(line);
            if let Some(port) = done {
                let _ = tx.send((port, lines));
                return;
            }
        }
    });
    let (port, lines) = rx.recv_timeout(Duration::from_secs(30)).expect("awanfs did not print listening port");
    (child, port, lines)
}

#[tokio::test]
async fn sse_master_key_file_cli_parsing() {
    let raw = [0x5Au8; 32];
    let k_raw = SseMasterKey::parse(&raw).unwrap();
    let hex_str: String = raw.iter().map(|b| format!("{:02x}", b)).collect();
    let k_hex = SseMasterKey::parse(format!(" {} \n", hex_str).as_bytes()).unwrap();
    let b64_str = base64_encode(&raw);
    let k_b64 = SseMasterKey::parse(format!("{}\n", b64_str).as_bytes()).unwrap();
    assert!(!format!("{:?}", k_raw).contains("90"));
    let short_err = SseMasterKey::parse(b"too-short").expect_err("short master key must fail");
    assert!(!short_err.is_empty());

    let dir = temp_dir("cli_mkey");
    let _g = DirGuard(dir.clone());
    let key_path = dir.join("master.key");
    std::fs::write(&key_path, hex_str.as_bytes()).unwrap();
    // The master key file must be mode 600 on Unix (#602); a loose mode is refused at startup.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let (_child, port, lines) = spawn_awanfs_cli(&dir, &["--sse-master-key-file", key_path.to_str().unwrap()]);
    assert!(lines.iter().any(|l| l.contains("SSE-S3 master key: loaded")), "startup lines: {:?}", lines);
    let c = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", port);
    assert_eq!(c.put(format!("{}/cli-s3", base)).send().await.unwrap().status(), StatusCode::OK);
    let put = c.put(format!("{}/cli-s3/k", base)).header(HDR_SSE, "AES256").body("cli-sse-s3").send().await.unwrap();
    assert_eq!(put.status(), StatusCode::OK);
    let get = c.get(format!("{}/cli-s3/k", base)).send().await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(get.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
    assert_eq!(get.text().await.unwrap(), "cli-sse-s3");
    drop((k_hex, k_b64));
}

/// #602: like the SSE-KMS keys file (#576), the SSE-S3 master key file is refused on Unix when
/// group or others can read it; at mode 600 it loads.
#[cfg(unix)]
#[test]
fn sse_master_key_file_refused_when_readable_by_others() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("mkey_mode");
    let _g = DirGuard(dir.clone());
    let key_path = dir.join("master.key");
    let hex_str: String = [0x5Au8; 32].iter().map(|b| format!("{:02x}", b)).collect();
    std::fs::write(&key_path, hex_str.as_bytes()).unwrap();

    for mode in [0o644u32, 0o640, 0o604] {
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(mode)).unwrap();
        let err = SseMasterKey::from_file(&key_path)
            .expect_err(&format!("master key file at mode {:o} must be refused", mode));
        assert!(err.contains(&key_path.display().to_string()), "error must name the path: {}", err);
        assert!(err.contains("chmod 600"), "error must say chmod 600: {}", err);
        assert!(!err.contains(&hex_str), "error must not echo the key: {}", err);
    }

    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let loaded = SseMasterKey::from_file(&key_path).expect("master key file at mode 600 loads");
    let expected = SseMasterKey::parse(hex_str.as_bytes()).unwrap();
    let dek = s3_server::sse::SseDek::from_raw([0x11u8; 32]);
    let a = loaded.wrap_dek_with_nonce(&dek, [7u8; 12]).unwrap();
    let b = expected.wrap_dek_with_nonce(&dek, [7u8; 12]).unwrap();
    assert_eq!(a, b, "key loaded from the file equals the parsed key");
}


/// Writes a master key file at mode 600 on Unix, as the server requires (#602).
fn write_key_file(path: &std::path::Path, contents: impl AsRef<[u8]>) {
    std::fs::write(path, contents).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

#[tokio::test]
async fn sse_s3_master_key_rotation_single_multipart_copy_and_retire() {
    let dir = temp_dir("rotate_s3");
    let _g = DirGuard(dir.clone());
    let k1_raw = [0x17u8; 32];
    let k2_raw = [0x9Eu8; 32];
    let hex_k1: String = k1_raw.iter().map(|b| format!("{:02x}", b)).collect();
    let hex_k2: String = k2_raw.iter().map(|b| format!("{:02x}", b)).collect();
    let key_path = dir.join("master.keys");
    let c = reqwest::Client::new();

    let single_data = pseudo_bytes(9_000, 101);
    let p1 = pseudo_bytes(70_000, 102);
    let p2 = pseudo_bytes(12_000, 103);
    let mut mpu_data = p1.clone();
    mpu_data.extend_from_slice(&p2);
    let copy_data = pseudo_bytes(5_000, 104);
    let new_k2_data = pseudo_bytes(4_096, 105);

    // Phase 1: write single, multipart, and copy SSE-S3 objects under K1
    write_key_file(&key_path, format!("{}\n", hex_k1));
    {
        let mk = SseMasterKey::from_file(&key_path).unwrap();
        let (base, h, st) = spawn_with_master(&dir, Some(mk)).await;
        st.multipart
            .enforce_min_part_size
            .store(false, std::sync::atomic::Ordering::SeqCst);

        assert_eq!(c.put(format!("{}/rot-bkt", base)).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            c.put(format!("{}/rot-bkt/single", base))
                .header(HDR_SSE, "AES256")
                .body(single_data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let init = c
            .post(format!("{}/rot-bkt/mpu?uploads", base))
            .header(HDR_SSE, "AES256")
            .send()
            .await
            .unwrap();
        assert_eq!(init.status(), StatusCode::OK);
        let uid = extract_tag(&init.text().await.unwrap(), "UploadId").unwrap();
        let r1 = c
            .put(format!("{}/rot-bkt/mpu?partNumber=1&uploadId={}", base, uid))
            .body(p1.clone())
            .send()
            .await
            .unwrap();
        let et1 = r1.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let r2 = c
            .put(format!("{}/rot-bkt/mpu?partNumber=2&uploadId={}", base, uid))
            .body(p2.clone())
            .send()
            .await
            .unwrap();
        let et2 = r2.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let comp = c
            .post(format!("{}/rot-bkt/mpu?uploadId={}", base, uid))
            .body(format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
                et1, et2
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(comp.status(), StatusCode::OK);

        assert_eq!(
            c.put(format!("{}/rot-bkt/src-plain", base))
                .body(copy_data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let cp = c
            .put(format!("{}/rot-bkt/copied", base))
            .header("x-amz-copy-source", "/rot-bkt/src-plain")
            .header(HDR_SSE, "AES256")
            .send()
            .await
            .unwrap();
        assert_eq!(cp.status(), StatusCode::OK);
        h.shutdown();
    }

    // Phase 2: restart with K2\n# previous\nK1\n -> all K1 objects read; new PUT uses v2 + key_fp(K2)
    write_key_file(&key_path, format!("{}\n# retired key\n{}\n", hex_k2, hex_k1));
    {
        let mk = SseMasterKey::from_file(&key_path).unwrap();
        let (base, h, st) = spawn_with_master(&dir, Some(mk)).await;

        for (key, expected) in [
            ("single", single_data.as_slice()),
            ("mpu", mpu_data.as_slice()),
            ("copied", copy_data.as_slice()),
        ] {
            let g = c.get(format!("{}/rot-bkt/{}", base, key)).send().await.unwrap();
            assert_eq!(g.status(), StatusCode::OK, "get {} after K2+K1 restart", key);
            assert_eq!(g.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");
            assert_eq!(g.bytes().await.unwrap().as_ref(), expected);
        }

        assert_eq!(
            c.put(format!("{}/rot-bkt/new-k2", base))
                .header(HDR_SSE, "AES256")
                .body(new_k2_data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let b_id = st.engine.read().lookup_bucket("rot-bkt").unwrap();
        let meta = st.engine.read().get_object(b_id, b"new-k2").unwrap();
        let view = st
            .object_view_for(b_id, "new-k2", 0, meta.vol_offset, unpack_flags(meta.bucket_flags))
            .unwrap();
        let raw_sse = view.attrs.get(TAG_SSE).expect("TAG_SSE must be stored");
        assert_eq!(raw_sse.len(), 88, "new write must store 88-byte v3 TAG_SSE");
        assert_eq!(raw_sse[0], 3, "version byte must be 3");
        assert_eq!(raw_sse[1], 2, "mode byte must be 2");
        assert_eq!(raw_sse[2], 2, "cipher byte must be 2 (AWE2)");
        let want_fp2 = hmac_sha256(&k2_raw, b"awanfs-sse-s3-key-id-v1");
        assert_eq!(&raw_sse[80..88], &want_fp2[..8]);

        let g_new = c.get(format!("{}/rot-bkt/new-k2", base)).send().await.unwrap();
        assert_eq!(g_new.status(), StatusCode::OK);
        assert_eq!(g_new.bytes().await.unwrap().as_ref(), new_k2_data.as_slice());
        h.shutdown();
    }

    // Phase 3: restart with K2 alone -> K1 objects fail with 500 and no plaintext; K2 object reads
    write_key_file(&key_path, format!("{}\n", hex_k2));
    {
        let mk = SseMasterKey::from_file(&key_path).unwrap();
        let (base, h, _st) = spawn_with_master(&dir, Some(mk)).await;

        for (key, forbidden) in [
            ("single", &single_data[..64]),
            ("mpu", &mpu_data[..64]),
            ("copied", &copy_data[..64]),
        ] {
            let g = c.get(format!("{}/rot-bkt/{}", base, key)).send().await.unwrap();
            assert_eq!(g.status(), StatusCode::INTERNAL_SERVER_ERROR, "K1 object {} must fail under K2 only", key);
            let body = g.bytes().await.unwrap();
            assert!(!body.windows(forbidden.len()).any(|w| w == forbidden), "plaintext leaked for {}", key);
        }

        let g_new = c.get(format!("{}/rot-bkt/new-k2", base)).send().await.unwrap();
        assert_eq!(g_new.status(), StatusCode::OK);
        assert_eq!(g_new.bytes().await.unwrap().as_ref(), new_k2_data.as_slice());
        h.shutdown();
    }
}

#[test]
fn sse_s3_v1_76b_fixture_reads_under_multi_key_k2_then_k1() {
    // Exact 76-byte v1 TAG_SSE record + AWE1 ciphertext produced by unmodified main:
    // K1 = [0x17; 32], DEK = [0x33; 32], wrap_nonce = [0xAA; 12], nonce_prefix = [1, 2, 3, 4], plaintext = b"hello-v1-key!"
    const V1_FIXTURE_76B: [u8; 76] = [
        1, 2, 1, 0, 1, 2, 3, 4, 13, 0, 0, 0, 0, 0, 0, 0, 170, 170, 170, 170, 170, 170, 170, 170,
        170, 170, 170, 170, 2, 177, 121, 211, 109, 229, 72, 70, 89, 121, 96, 48, 119, 140, 29, 157,
        213, 226, 25, 46, 127, 8, 74, 235, 153, 126, 252, 117, 200, 172, 9, 202, 252, 193, 178, 0,
        28, 120, 43, 81, 105, 173, 196, 174, 62, 0, 90, 91,
    ];
    const V1_AWE1_CT: [u8; 45] = [
        65, 87, 69, 49, 13, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 216, 101, 70, 252, 80, 221, 54, 5,
        34, 100, 49, 249, 126, 44, 39, 165, 124, 241, 49, 133, 46, 155, 102, 176, 148, 240, 17, 166,
        73,
    ];

    assert_eq!(SseAttr::plaintext_size_from_raw(&V1_FIXTURE_76B), Some(13));
    let v1_attr = SseAttr::decode(&V1_FIXTURE_76B).expect("76-byte v1 TAG_SSE fixture must decode");
    assert_eq!(v1_attr.encode(), V1_FIXTURE_76B);

    let hex_k1: String = [0x17u8; 32].iter().map(|b| format!("{:02x}", b)).collect();
    let hex_k2: String = [0x9Eu8; 32].iter().map(|b| format!("{:02x}", b)).collect();
    let ring = SseMasterKey::parse(format!("{}\n{}\n", hex_k2, hex_k1).as_bytes()).unwrap();

    let dek = authorize_read_sse(Some(&v1_attr), None, Some(&ring), None)
        .expect("v1 fixture must unwrap under K2\\nK1")
        .expect("DEK present");
    let plain = decrypt_full(&dek, Some([1, 2, 3, 4]), 0, 13, &V1_AWE1_CT).unwrap();
    assert_eq!(plain, b"hello-v1-key!");

    let k2_only = SseMasterKey::parse(hex_k2.as_bytes()).unwrap();
    let err = authorize_read_sse(Some(&v1_attr), None, Some(&k2_only), None).unwrap_err();
    assert_eq!(err.status, 500);
}

#[tokio::test]
async fn sse_master_key_file_cli_multiline_comments_and_duplicate_refused() {
    let dir = temp_dir("cli_mkey_rot");
    let _g = DirGuard(dir.clone());
    let hex_k1: String = [0x17u8; 32].iter().map(|b| format!("{:02x}", b)).collect();
    let b64_k2 = base64_encode(&[0x9Eu8; 32]);

    let key_path = dir.join("multi.keys");
    write_key_file(&key_path, format!("# primary\n{}\n\n# legacy\n{}\n", b64_k2, hex_k1));
    let (_child, _port, lines) = spawn_awanfs_cli(&dir, &["--sse-master-key-file", key_path.to_str().unwrap()]);
    assert!(
        lines.iter().any(|l| l.contains("SSE-S3 master key: loaded")),
        "startup lines: {:?}",
        lines
    );

    let dup_path = dir.join("dup.keys");
    let b64_k1 = base64_encode(&[0x17u8; 32]);
    write_key_file(&dup_path, format!("{}\n{}\n", hex_k1, b64_k1));
    let out = Command::new(env!("CARGO_BIN_EXE_awanfs"))
        .args(["--port", "0", "--listen", "127.0.0.1", "--allow-anonymous", "--data-dir"])
        .arg(&dir)
        .args(["--sse-master-key-file"])
        .arg(&dup_path)
        .output()
        .expect("run awanfs with duplicate master keys");
    assert_eq!(out.status.code(), Some(2), "duplicate master keys must refuse startup with exit 2");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.to_lowercase().contains("duplicate"),
        "expected duplicate key diagnostic on stderr, got: {}",
        stderr
    );
}
