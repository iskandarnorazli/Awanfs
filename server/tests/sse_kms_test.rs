//! #121 PR 3/3: Server-Side Encryption with KMS-Managed Keys (SSE-KMS, aws:kms).

use md5::{Digest, Md5};
use reqwest::StatusCode;
use s3_server::bucket_config::{base64_encode, ConfigKind};
use s3_server::iam::ReloadingIam;
use s3_server::meta_index::{unpack_flags, FLAG_COMPRESSED};
use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig};
use s3_server::sse::{
    SseAttr, SseKmsStore, SseMasterKey, HDR_SSE, HDR_SSE_C_ALGO, HDR_SSE_C_KEY,
    HDR_SSE_C_KEY_MD5, HDR_SSE_KMS_CONTEXT, HDR_SSE_KMS_KEY_ID, SSE_KMS_MIN_ATTR_LEN,
};
use s3_server::{
    compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
    ServerHandle, SigV4KeyCache, STREAM_PUT_MIN,
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const KEY_C_B64: &str = "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=";
const MD5_C_B64: &str = "DWygnHRtgiJ77HCm+1rvHw==";
const KMS_KEY_1: &str = "testkey-1";
const KMS_KEY_2: &str = "testkey-2";

fn test_kms_store() -> SseKmsStore {
    let mut m = BTreeMap::new();
    m.insert(KMS_KEY_1.to_string(), SseMasterKey::from_raw([0x31u8; 32]));
    m.insert(KMS_KEY_2.to_string(), SseMasterKey::from_raw([0x42u8; 32]));
    SseKmsStore::from_map(m)
}

fn wrong_kms_store() -> SseKmsStore {
    let mut m = BTreeMap::new();
    m.insert(KMS_KEY_1.to_string(), SseMasterKey::from_raw([0x99u8; 32]));
    m.insert(KMS_KEY_2.to_string(), SseMasterKey::from_raw([0xAAu8; 32]));
    SseKmsStore::from_map(m)
}

fn partial_kms_store() -> SseKmsStore {
    let mut m = BTreeMap::new();
    m.insert(KMS_KEY_2.to_string(), SseMasterKey::from_raw([0x42u8; 32]));
    SseKmsStore::from_map(m)
}

fn test_master_key() -> SseMasterKey {
    SseMasterKey::from_raw([0x17u8; 32])
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_ssekms_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn spawn_with_kms(
    dir: &Path,
    kms: Option<SseKmsStore>,
    master: Option<SseMasterKey>,
) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let mut inner = S3ServiceState::try_with_data_dir(dir).unwrap();
    inner.sse_kms_store = kms.map(Arc::new);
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

async fn spawn_compressed_with_kms(
    dir: &Path,
    kms: Option<SseKmsStore>,
) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let cfg = dir.join("awanfs.toml");
    std::fs::write(&cfg, "[[buckets]]\nname = \"comp-ssekms\"\ncompression = \"zstd\"\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let iam = ReloadingIam::open(&cfg).unwrap();
    let mut inner = S3ServiceState::try_with_data_dir(dir).unwrap();
    inner.sse_kms_store = kms.map(Arc::new);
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
async fn sse_kms_without_keys_file_returns_501_and_missing_or_unknown_key_returns_400() {
    let dir1 = temp_dir("nokms501");
    let _g1 = DirGuard(dir1.clone());
    let (base1, h1, st1) = spawn_with_kms(&dir1, None, None).await;
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/bkt-501", base1)).send().await.unwrap().status(), StatusCode::OK);
    let r_exp = c
        .put(format!("{}/bkt-501/secret", base1))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
        .body("kms-plaintext")
        .send()
        .await
        .unwrap();
    assert_eq!(r_exp.status(), StatusCode::NOT_IMPLEMENTED);

    let r_mpu = c
        .post(format!("{}/bkt-501/mp?uploads", base1))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
        .send()
        .await
        .unwrap();
    assert_eq!(r_mpu.status(), StatusCode::NOT_IMPLEMENTED);

    assert_eq!(c.put(format!("{}/bkt-501/plain", base1)).body("ok").send().await.unwrap().status(), StatusCode::OK);
    let r_cp = c
        .put(format!("{}/bkt-501/cp-kms", base1))
        .header("x-amz-copy-source", "/bkt-501/plain")
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
        .send()
        .await
        .unwrap();
    assert_eq!(r_cp.status(), StatusCode::NOT_IMPLEMENTED);

    // PutBucketEncryption aws:kms with no keys file -> 400 InvalidArgument (#614, owner decision).
    let pbe = c.put(format!("{}/bkt-501?encryption", base1)).body(sse_kms_xml(KMS_KEY_1)).send().await.unwrap();
    assert_eq!(pbe.status(), StatusCode::BAD_REQUEST);
    assert!(pbe.text().await.unwrap().contains("<Code>InvalidArgument</Code>"));
    // A default stored while a keys file was loaded, served after a restart without it: set
    // directly, as the API now refuses it. A plain PUT -> 501, nothing stored.
    {
        let b_id = st1.engine.read().lookup_bucket("bkt-501").unwrap();
        st1.bucket_configs
            .lock()
            .put_config(b_id, ConfigKind::Encryption, sse_kms_xml(KMS_KEY_1).as_bytes())
            .unwrap();
    }
    let r_def = c.put(format!("{}/bkt-501/def-fail", base1)).body("kms-def").send().await.unwrap();
    assert_eq!(r_def.status(), StatusCode::NOT_IMPLEMENTED);
    assert_eq!(c.get(format!("{}/bkt-501/secret", base1)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(c.get(format!("{}/bkt-501/def-fail", base1)).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    let mut files = Vec::new();
    collect_files(&dir1, &mut files);
    for p in files.iter().filter(|p| p.extension().is_some_and(|e| e == "dat")) {
        let raw = std::fs::read(p).unwrap();
        assert!(!raw.windows(b"kms-plaintext".len()).any(|w| w == b"kms-plaintext"));
        assert!(!raw.windows(b"kms-def".len()).any(|w| w == b"kms-def"));
    }
    let _ = st1;
    h1.shutdown();

    let dir2 = temp_dir("kms_bad400");
    let _g2 = DirGuard(dir2.clone());
    let (base2, h2, st2) = spawn_with_kms(&dir2, Some(test_kms_store()), Some(test_master_key())).await;
    assert_eq!(c.put(format!("{}/bkt-400", base2)).send().await.unwrap().status(), StatusCode::OK);

    // aws:kms without key-id -> 400 InvalidArgument
    let no_kid = c.put(format!("{}/bkt-400/k1", base2)).header(HDR_SSE, "aws:kms").body("a").send().await.unwrap();
    assert_eq!(no_kid.status(), StatusCode::BAD_REQUEST);

    // key-id without aws:kms -> 400 InvalidArgument
    let not_decl = c.put(format!("{}/bkt-400/k2", base2)).header(HDR_SSE_KMS_KEY_ID, KMS_KEY_2).body("a").send().await.unwrap();
    assert_eq!(not_decl.status(), StatusCode::BAD_REQUEST);

    // encryption-context invalid combos & malformed JSON/base64 -> 400 InvalidArgument
    let ctx_ok = base64_encode(br#"{"env":"prod","app":"awanfs"}"#);
    assert_eq!(
        c.put(format!("{}/bkt-400/c1", base2)).header(HDR_SSE_KMS_CONTEXT, &ctx_ok).body("a").send().await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        c.put(format!("{}/bkt-400/c2", base2))
            .header(HDR_SSE, "AES256")
            .header(HDR_SSE_KMS_CONTEXT, &ctx_ok)
            .body("a")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        with_ssec(c.put(format!("{}/bkt-400/c3", base2)), KEY_C_B64, MD5_C_B64)
            .header(HDR_SSE_KMS_CONTEXT, &ctx_ok)
            .body("a")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    for bad_ctx in ["!!!not-b64".to_string(), base64_encode(b"[1,2]"), base64_encode(br#"{"a":123}"#)] {
        assert_eq!(
            c.put(format!("{}/bkt-400/cbad", base2))
                .header(HDR_SSE, "aws:kms")
                .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
                .header(HDR_SSE_KMS_CONTEXT, &bad_ctx)
                .body("a")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }

    // Unknown key id -> 400 KMS.NotFoundException across PUT, default PUT, MPU, CopyObject
    let unk = c
        .put(format!("{}/bkt-400/unk", base2))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "testkey-not-present")
        .body("a")
        .send()
        .await
        .unwrap();
    assert_eq!(unk.status(), StatusCode::BAD_REQUEST);
    assert!(unk.text().await.unwrap().contains("<Code>KMS.NotFoundException</Code>"));

    let unk_mpu = c
        .post(format!("{}/bkt-400/unkmp?uploads", base2))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "testkey-not-present")
        .send()
        .await
        .unwrap();
    assert_eq!(unk_mpu.status(), StatusCode::BAD_REQUEST);
    assert!(unk_mpu.text().await.unwrap().contains("<Code>KMS.NotFoundException</Code>"));

    // PutBucketEncryption naming a key the keys file does not hold -> 400 InvalidArgument (#614).
    let pbe = c.put(format!("{}/bkt-400?encryption", base2)).body(sse_kms_xml("testkey-not-present")).send().await.unwrap();
    assert_eq!(pbe.status(), StatusCode::BAD_REQUEST);
    assert!(pbe.text().await.unwrap().contains("<Code>InvalidArgument</Code>"));
    // A default whose key was later removed from the keys file: set directly; a plain PUT -> 400
    // KMS.NotFoundException.
    {
        let b_id = st2.engine.read().lookup_bucket("bkt-400").unwrap();
        st2.bucket_configs
            .lock()
            .put_config(b_id, ConfigKind::Encryption, sse_kms_xml("testkey-not-present").as_bytes())
            .unwrap();
    }
    let unk_def = c.put(format!("{}/bkt-400/unkdef", base2)).body("a").send().await.unwrap();
    assert_eq!(unk_def.status(), StatusCode::BAD_REQUEST);
    assert!(unk_def.text().await.unwrap().contains("<Code>KMS.NotFoundException</Code>"));

    h2.shutdown();
}

#[tokio::test]
async fn sse_kms_explicit_default_and_context_roundtrip_opaque_etag_and_ranges() {
    let dir = temp_dir("kms_single");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_kms(&dir, Some(test_kms_store()), Some(test_master_key())).await;
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/bkt-kms", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/bkt-kdef", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/bkt-kdef?encryption", base))
            .body(sse_kms_xml(KMS_KEY_1))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let ctx_b64 = base64_encode(br#"{"z":"last","a":"first"}"#);
    let sizes: &[usize] = &[0, 1, 13, 1024, 64 * 1024, 64 * 1024 + 1, 1024 * 1024, (STREAM_PUT_MIN as usize) + 65_539];
    for (idx, &sz) in sizes.iter().enumerate() {
        let data = pseudo_bytes(sz, (idx as u64) + 21);
        let plain_etag = format!("\"{}\"", md5_hex(&data));

        // Explicit aws:kms with encryption context
        let u_exp = format!("{}/bkt-kms/obj_{}", base, sz);
        let put_exp = c
            .put(&u_exp)
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
            .header(HDR_SSE_KMS_CONTEXT, &ctx_b64)
            .header("content-length", sz.to_string())
            .body(data.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put_exp.status(), StatusCode::OK);
        assert_eq!(put_exp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
        assert_eq!(put_exp.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
        let put_etag = put_exp.headers().get("etag").unwrap().to_str().unwrap().to_string();
        assert_ne!(put_etag, plain_etag, "SSE-KMS ETag must be opaque (ciphertext MD5, Requirement 10)");

        let get_exp = c.get(&u_exp).send().await.unwrap();
        assert_eq!(get_exp.status(), StatusCode::OK);
        assert_eq!(get_exp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
        assert_eq!(get_exp.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
        assert_eq!(get_exp.headers().get("etag").unwrap().to_str().unwrap(), put_etag);
        assert_eq!(get_exp.headers().get("content-length").unwrap().to_str().unwrap(), sz.to_string());
        assert_eq!(get_exp.bytes().await.unwrap().as_ref(), data.as_slice());

        // Bucket default aws:kms
        let u_def = format!("{}/bkt-kdef/obj_{}", base, sz);
        let put_def = c
            .put(&u_def)
            .header("content-length", sz.to_string())
            .body(data.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put_def.status(), StatusCode::OK);
        assert_eq!(put_def.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
        assert_eq!(put_def.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);

        let head_def = c.head(&u_def).send().await.unwrap();
        assert_eq!(head_def.status(), StatusCode::OK);
        assert_eq!(head_def.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
        assert_eq!(head_def.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
        assert_eq!(head_def.headers().get("content-length").unwrap().to_str().unwrap(), sz.to_string());

        // Sending SSE headers on GET/HEAD -> 400 InvalidArgument
        assert_eq!(
            c.head(&u_def)
                .header(HDR_SSE, "aws:kms")
                .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            c.get(&u_def).header(HDR_SSE_KMS_CONTEXT, &ctx_b64).send().await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            with_ssec(c.get(&u_def), KEY_C_B64, MD5_C_B64).send().await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }

    // Range GET on streamed 5 MiB SSE-KMS object touches only overlapped chunks and never caches plaintext
    let big_sz = (STREAM_PUT_MIN as usize) + 65_539;
    let big_data = pseudo_bytes(big_sz, 7 + 21);
    let snap = st.work.snapshot();
    let start = 128 * 1024 + 37;
    let end = start + 8_191;
    let r = c
        .get(format!("{}/bkt-kms/obj_{}", base, big_sz))
        .header("Range", format!("bytes={}-{}", start, end))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r.bytes().await.unwrap().as_ref(), &big_data[start..=end]);
    let d = st.work.snapshot().since(&snap);
    // At most 4 chunk reads, plus one positioned read of the needle's first sector for its
    // attributes (#612: the volume is no longer mapped, so that read is counted).
    assert!(d.disk_reads <= 5, "range GET read too many chunks: {}", d.disk_reads);
    assert_eq!(st.payload_cache.len(), 0, "SSE-KMS plaintext must never enter payload_cache");

    h.shutdown();
}

#[tokio::test]
async fn sse_kms_plaintext_and_keys_never_on_disk_tampered_context_or_missing_key_fails_closed() {
    let dir = temp_dir("kms_disk");
    let _g = DirGuard(dir.clone());
    let c = reqwest::Client::new();
    let secret = b"TOP-SECRET-KMS-PAYLOAD-DO-NOT-LEAK-IN-VOLUME-0123456789";
    let mut payload = secret.repeat(200);
    payload.extend_from_slice(b"END_KMS_MARKER");
    let ctx_b64 = base64_encode(br#"{"tenant":"acme"}"#);

    {
        let (base, h, st) = spawn_compressed_with_kms(&dir, Some(test_kms_store())).await;
        st.set_volume_span(512 * 1024);
        assert_eq!(c.put(format!("{}/comp-ssekms", base)).send().await.unwrap().status(), StatusCode::OK);
        let put = c
            .put(format!("{}/comp-ssekms/sec", base))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
            .header(HDR_SSE_KMS_CONTEXT, &ctx_b64)
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);

        let b_id = st.engine.read().lookup_bucket("comp-ssekms").unwrap();
        let m = st.engine.read().get_object(b_id, b"sec").unwrap();
        assert_eq!(unpack_flags(m.bucket_flags) & FLAG_COMPRESSED, 0, "SSE-KMS must skip zstd compression");
        let view = st.object_view_for(b_id, "sec", 0, m.vol_offset, unpack_flags(m.bucket_flags)).unwrap();
        let attr = view.attrs.sse().unwrap().expect("TAG_SSE present");
        let enc = attr.encode();
        assert!(enc.len() >= SSE_KMS_MIN_ATTR_LEN);
        match attr {
            SseAttr::SseKms { ref key_id, ref context_json, .. } => {
                assert_eq!(key_id, KMS_KEY_1);
                assert_eq!(context_json, r#"{"tenant":"acme"}"#);
            }
            other => panic!("expected SseKms attr, got {:?}", other),
        }

        // Untampered TAG_SSE v3 unwraps cleanly with matching object context; tampering context_json fails AEAD unwrap
        let obj_ctx = s3_server::sse::SseObjectContext::new(b_id, "sec", 0);
        assert!(
            s3_server::sse::authorize_read_sse_with_context(
                Some(&attr),
                None,
                None,
                Some(&test_kms_store()),
                &obj_ctx,
            )
            .is_ok(),
            "untampered TAG_SSE v3 must unwrap with matching context"
        );
        let mut tampered_attr = attr.clone();
        if let SseAttr::SseKms { ref mut context_json, .. } = tampered_attr {
            *context_json = r#"{"tenant":"evil"}"#.to_string();
        }
        let tamper_err = s3_server::sse::authorize_read_sse_with_context(
            Some(&tampered_attr),
            None,
            None,
            Some(&test_kms_store()),
            &obj_ctx,
        )
        .expect_err("tampered context_json must fail AEAD unwrap");
        assert_eq!(tamper_err.status, 500);

        let filler = vec![b'F'; 350 * 1024];
        assert_eq!(c.put(format!("{}/comp-ssekms/f", base)).body(filler.clone()).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(c.put(format!("{}/comp-ssekms/f", base)).body(filler).send().await.unwrap().status(), StatusCode::OK);
        let report = st.perform_online_compaction().await.unwrap();
        assert!(report.live_needles_copied >= 1);
        let g = c.get(format!("{}/comp-ssekms/sec", base)).send().await.unwrap();
        assert_eq!(g.status(), StatusCode::OK);
        assert_eq!(g.bytes().await.unwrap().as_ref(), payload.as_slice());
        assert_eq!(st.payload_cache.len(), 0);
        h.shutdown();
    }

    let mut files = Vec::new();
    collect_files(&dir, &mut files);
    let mut found_dat = false;
    for p in files.iter().filter(|p| p.extension().is_some_and(|e| e == "dat")) {
        found_dat = true;
        let raw = std::fs::read(p).unwrap();
        assert!(!raw.windows(secret.len()).any(|w| w == secret));
        assert!(!raw.windows(32).any(|w| w == [0x31u8; 32]));
    }
    assert!(found_dat);

    // Restart with same KMS store succeeds
    {
        let (base, h, _st) = spawn_compressed_with_kms(&dir, Some(test_kms_store())).await;
        let g = c.get(format!("{}/comp-ssekms/sec", base)).send().await.unwrap();
        assert_eq!(g.status(), StatusCode::OK);
        assert_eq!(g.bytes().await.unwrap().as_ref(), payload.as_slice());
        h.shutdown();
    }
    // Restart with wrong key material -> 500
    {
        let (base, h, _st) = spawn_compressed_with_kms(&dir, Some(wrong_kms_store())).await;
        assert_eq!(c.get(format!("{}/comp-ssekms/sec", base)).send().await.unwrap().status(), StatusCode::INTERNAL_SERVER_ERROR);
        h.shutdown();
    }
    // Restart with key removed -> 500
    {
        let (base, h, _st) = spawn_compressed_with_kms(&dir, Some(partial_kms_store())).await;
        assert_eq!(c.get(format!("{}/comp-ssekms/sec", base)).send().await.unwrap().status(), StatusCode::INTERNAL_SERVER_ERROR);
        h.shutdown();
    }
    // Restart with no KMS store -> 500
    {
        let (base, h, _st) = spawn_compressed_with_kms(&dir, None).await;
        assert_eq!(c.get(format!("{}/comp-ssekms/sec", base)).send().await.unwrap().status(), StatusCode::INTERNAL_SERVER_ERROR);
        h.shutdown();
    }
}

#[tokio::test]
async fn sse_kms_multipart_explicit_default_key_headers_and_fsm_refusals() {
    let dir = temp_dir("kms_mpu");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_kms(&dir, Some(test_kms_store()), Some(test_master_key())).await;
    st.multipart.enforce_min_part_size.store(false, std::sync::atomic::Ordering::SeqCst);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/mpu-kms", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/mpu-plain", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(c.put(format!("{}/mpu-kdef", base)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/mpu-kdef?encryption", base))
            .body(sse_kms_xml(KMS_KEY_1))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let init = c
        .post(format!("{}/mpu-kms/obj?uploads", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
        .send()
        .await
        .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    assert_eq!(init.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    assert_eq!(init.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
    let uid = extract_tag(&init.text().await.unwrap(), "UploadId").unwrap();

    let p1 = pseudo_bytes(130 * 1024, 91);
    let p2 = pseudo_bytes(50_000, 92);

    // Sending SSE-C or AES256 on SSE-KMS upload -> 400
    assert_eq!(
        with_ssec(c.put(format!("{}/mpu-kms/obj?partNumber=1&uploadId={}", base, uid)), KEY_C_B64, MD5_C_B64)
            .body(p1.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        c.put(format!("{}/mpu-kms/obj?partNumber=1&uploadId={}", base, uid))
            .header(HDR_SSE, "AES256")
            .body(p1.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    // Part 1 with matching aws:kms + key-id succeeds; Part 2 with omitted or different KMS headers also succeeds (ceph test_sse_kms_multipart_invalid_chunks_1/_2)
    let r1 = c
        .put(format!("{}/mpu-kms/obj?partNumber=1&uploadId={}", base, uid))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
        .body(p1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    let _etag1 = r1.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let r1_diff = c
        .put(format!("{}/mpu-kms/obj?partNumber=1&uploadId={}", base, uid))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, "testkey-not-present")
        .body(p1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r1_diff.status(), StatusCode::OK);
    let etag1 = r1_diff.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let r2 = c.put(format!("{}/mpu-kms/obj?partNumber=2&uploadId={}", base, uid)).body(p2.clone()).send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let etag2 = r2.headers().get("etag").unwrap().to_str().unwrap().to_string();

    // Unencrypted upload refuses aws:kms part
    let plain_init = c.post(format!("{}/mpu-plain/plain?uploads", base)).send().await.unwrap();
    let plain_uid = extract_tag(&plain_init.text().await.unwrap(), "UploadId").unwrap();
    assert_eq!(
        c.put(format!("{}/mpu-plain/plain?partNumber=1&uploadId={}", base, plain_uid))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
            .body(vec![0u8; 64])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(c.delete(format!("{}/mpu-plain/plain?uploadId={}", base, plain_uid)).send().await.unwrap().status(), StatusCode::NO_CONTENT);

    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        etag1, etag2
    );
    let comp = c
        .post(format!("{}/mpu-kms/obj?uploadId={}", base, uid))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
        .body(complete_xml)
        .send()
        .await
        .unwrap();
    assert_eq!(comp.status(), StatusCode::OK);
    assert_eq!(comp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    assert_eq!(comp.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);

    let mut full = p1.clone();
    full.extend_from_slice(&p2);
    let get = c.get(format!("{}/mpu-kms/obj", base)).send().await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(get.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    assert_eq!(get.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
    assert_eq!(get.bytes().await.unwrap().as_ref(), full.as_slice());

    let span = c
        .get(format!("{}/mpu-kms/obj", base))
        .header("Range", format!("bytes={}-{}", p1.len() - 10, p1.len() + 19))
        .send()
        .await
        .unwrap();
    assert_eq!(span.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(span.bytes().await.unwrap().as_ref(), &full[(p1.len() - 10)..=(p1.len() + 19)]);

    let p1_get = c.get(format!("{}/mpu-kms/obj?partNumber=1", base)).send().await.unwrap();
    assert_eq!(p1_get.status(), StatusCode::OK);
    assert_eq!(p1_get.bytes().await.unwrap().as_ref(), p1.as_slice());

    // Bucket-default aws:kms multipart
    let def_init = c.post(format!("{}/mpu-kdef/defobj?uploads", base)).send().await.unwrap();
    assert_eq!(def_init.status(), StatusCode::OK);
    assert_eq!(def_init.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    assert_eq!(def_init.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
    let duid = extract_tag(&def_init.text().await.unwrap(), "UploadId").unwrap();
    let dr = c.put(format!("{}/mpu-kdef/defobj?partNumber=1&uploadId={}", base, duid)).body(p2.clone()).send().await.unwrap();
    let detag = dr.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let dcomp = c
        .post(format!("{}/mpu-kdef/defobj?uploadId={}", base, duid))
        .body(format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>", detag))
        .send()
        .await
        .unwrap();
    assert_eq!(dcomp.status(), StatusCode::OK);
    assert_eq!(dcomp.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);

    h.shutdown();
}

#[tokio::test]
async fn sse_kms_copy_and_upload_part_copy_matrix_including_key_rotation_and_streamed() {
    let dir = temp_dir("kms_copy");
    let _g = DirGuard(dir.clone());
    let (base, h, st) = spawn_with_kms(&dir, Some(test_kms_store()), Some(test_master_key())).await;
    st.multipart.enforce_min_part_size.store(false, std::sync::atomic::Ordering::SeqCst);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/cpkms", base)).send().await.unwrap().status(), StatusCode::OK);
    let small = pseudo_bytes(90 * 1024, 105);
    let big = pseudo_bytes((STREAM_PUT_MIN as usize) + 65_537, 106);

    for (name, data) in [("small", &small), ("big", &big)] {
        assert_eq!(
            c.put(format!("{}/cpkms/src_plain_{}", base, name))
                .body(data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{}/cpkms/src_s3_{}", base, name))
                .header(HDR_SSE, "AES256")
                .body(data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            with_ssec(c.put(format!("{}/cpkms/src_c_{}", base, name)), KEY_C_B64, MD5_C_B64)
                .body(data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{}/cpkms/src_kms1_{}", base, name))
                .header(HDR_SSE, "aws:kms")
                .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
                .body(data.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // unencrypted / sse-s3 / sse-c -> sse-kms(k2)
        for (src_key, need_ssec) in [
            (format!("src_plain_{}", name), false),
            (format!("src_s3_{}", name), false),
            (format!("src_c_{}", name), true),
        ] {
            let mut req = c
                .put(format!("{}/cpkms/to_kms_{}_{}", base, src_key, name))
                .header("x-amz-copy-source", format!("/cpkms/{}", src_key))
                .header(HDR_SSE, "aws:kms")
                .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_2);
            if need_ssec {
                req = with_copy_ssec(req, KEY_C_B64, MD5_C_B64);
            }
            let cp = req.send().await.unwrap();
            assert_eq!(cp.status(), StatusCode::OK);
            assert_eq!(cp.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
            assert_eq!(cp.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_2);
            let g = c.get(format!("{}/cpkms/to_kms_{}_{}", base, src_key, name)).send().await.unwrap();
            assert_eq!(g.status(), StatusCode::OK);
            assert_eq!(g.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_2);
            assert_eq!(g.bytes().await.unwrap().as_ref(), data.as_slice());
        }

        // sse-kms(k1) -> self-copy key rotation to sse-kms(k2)
        let self_rot = c
            .put(format!("{}/cpkms/src_kms1_{}", base, name))
            .header("x-amz-copy-source", format!("/cpkms/src_kms1_{}", name))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_2)
            .send()
            .await
            .unwrap();
        assert_eq!(self_rot.status(), StatusCode::OK);
        assert_eq!(self_rot.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_2);
        let g_rot = c.get(format!("{}/cpkms/src_kms1_{}", base, name)).send().await.unwrap();
        assert_eq!(g_rot.status(), StatusCode::OK);
        assert_eq!(g_rot.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_2);
        assert_eq!(g_rot.bytes().await.unwrap().as_ref(), data.as_slice());

        // sse-kms(k2) -> sse-s3, sse-c, unencrypted
        let to_s3 = c
            .put(format!("{}/cpkms/to_s3_{}", base, name))
            .header("x-amz-copy-source", format!("/cpkms/src_kms1_{}", name))
            .header(HDR_SSE, "AES256")
            .send()
            .await
            .unwrap();
        assert_eq!(to_s3.status(), StatusCode::OK);
        assert_eq!(to_s3.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "AES256");

        let to_c = with_ssec(
            c.put(format!("{}/cpkms/to_c_{}", base, name)).header("x-amz-copy-source", format!("/cpkms/src_kms1_{}", name)),
            KEY_C_B64,
            MD5_C_B64,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(to_c.status(), StatusCode::OK);
        assert_eq!(
            with_ssec(c.get(format!("{}/cpkms/to_c_{}", base, name)), KEY_C_B64, MD5_C_B64)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            data.as_slice()
        );

        let to_plain = c
            .put(format!("{}/cpkms/src_kms1_{}", base, name))
            .header("x-amz-copy-source", format!("/cpkms/src_kms1_{}", name))
            .send()
            .await
            .unwrap();
        assert_eq!(to_plain.status(), StatusCode::OK);
        assert!(to_plain.headers().get(HDR_SSE).is_none());
        let gp = c.get(format!("{}/cpkms/src_kms1_{}", base, name)).send().await.unwrap();
        assert!(gp.headers().get(HDR_SSE).is_none());
        assert_eq!(gp.bytes().await.unwrap().as_ref(), data.as_slice());
    }

    // UploadPartCopy into an SSE-KMS multipart upload
    assert_eq!(
        c.put(format!("{}/cpkms/upc_src", base))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_1)
            .body(small.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let init = c
        .post(format!("{}/cpkms/upc_dst?uploads", base))
        .header(HDR_SSE, "aws:kms")
        .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_2)
        .send()
        .await
        .unwrap();
    let uid = extract_tag(&init.text().await.unwrap(), "UploadId").unwrap();
    let upc = c
        .put(format!("{}/cpkms/upc_dst?partNumber=1&uploadId={}", base, uid))
        .header("x-amz-copy-source", "/cpkms/upc_src")
        .header("x-amz-copy-source-range", "bytes=10-5009")
        .send()
        .await
        .unwrap();
    assert_eq!(upc.status(), StatusCode::OK);
    let etag1 = extract_tag(&upc.text().await.unwrap(), "ETag").unwrap();
    let comp = c
        .post(format!("{}/cpkms/upc_dst?uploadId={}", base, uid))
        .body(format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>", etag1))
        .send()
        .await
        .unwrap();
    assert_eq!(comp.status(), StatusCode::OK);
    let g_upc = c.get(format!("{}/cpkms/upc_dst", base)).send().await.unwrap();
    assert_eq!(g_upc.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    assert_eq!(g_upc.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_2);
    assert_eq!(g_upc.bytes().await.unwrap().as_ref(), &small[10..=5009]);

    h.shutdown();
}

async fn run_sigv4_post_kms_case(bucket: &str, use_default: bool) {
    let dir = temp_dir(bucket);
    let _g = DirGuard(dir.clone());
    let mut inner = S3ServiceState::try_with_data_dir(&dir).unwrap();
    inner.sse_kms_store = Some(Arc::new(test_kms_store()));
    let ak = "AKIAKMSPOST000000001";
    let sk = "kms-post-secret-key-00000000000000000000";
    inner.auth = AuthConfig {
        credentials: Some((ak.into(), sk.into())),
        allow_anonymous: false,
    };
    let st = Arc::new(inner);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let h = start_s3_reactor(addr, st).await.unwrap();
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
        c.put(format!("http://{}/{}", host, bucket))
            .header("x-amz-date", &date)
            .header("x-amz-content-sha256", &empty_hash)
            .header("authorization", sign_req("PUT", &format!("/{}", bucket), "", &empty_hash))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    if use_default {
        let enc_xml = sse_kms_xml(KMS_KEY_1);
        let enc_hash = sha256_hex(enc_xml.as_bytes());
        assert_eq!(
            c.put(format!("http://{}/{}?encryption", host, bucket))
                .header("x-amz-date", &date)
                .header("x-amz-content-sha256", &enc_hash)
                .header("authorization", sign_req("PUT", &format!("/{}", bucket), "encryption=", &enc_hash))
                .body(enc_xml)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }

    let (ed, et) = ymd_hms(now_secs + 6000);
    let exp = format!("{}-{}-{}T{}:{}:{}Z", &ed[0..4], &ed[4..6], &ed[6..8], &et[0..2], &et[2..4], &et[4..6]);
    let cred = format!("{}/{}", ak, scope);
    let policy_json = if use_default {
        format!(
            r#"{{"expiration":"{}","conditions":[{{"bucket":"{}"}},["starts-with","$key","foo"],{{"acl":"private"}},["starts-with","$Content-Type","text/plain"],{{"x-amz-algorithm":"AWS4-HMAC-SHA256"}},{{"x-amz-credential":"{}"}},{{"x-amz-date":"{}"}},["content-length-range",0,1024]]}}"#,
            exp, bucket, cred, date
        )
    } else {
        format!(
            r#"{{"expiration":"{}","conditions":[{{"bucket":"{}"}},["starts-with","$key","foo"],{{"acl":"private"}},["starts-with","$Content-Type","text/plain"],["starts-with","$x-amz-server-side-encryption",""],["starts-with","$x-amz-server-side-encryption-aws-kms-key-id",""],{{"x-amz-algorithm":"AWS4-HMAC-SHA256"}},{{"x-amz-credential":"{}"}},{{"x-amz-date":"{}"}},["content-length-range",0,1024]]}}"#,
            exp, bucket, cred, date
        )
    };
    let policy_b64 = base64_encode(policy_json.as_bytes());
    let k1 = hmac_sha256(format!("AWS4{}", sk).as_bytes(), &date.as_bytes()[..8]);
    let k2 = hmac_sha256(&k1, b"us-east-1");
    let k3 = hmac_sha256(&k2, b"s3");
    let skey = hmac_sha256(&k3, b"aws4_request");
    let form_sig: String = hmac_sha256(&skey, policy_b64.as_bytes()).iter().map(|b| format!("{:02x}", b)).collect();

    let boundary = "ssekms_post_boundary";
    let mut fields = vec![
        ("key", "foo.txt"),
        ("acl", "private"),
        ("Content-Type", "text/plain"),
        ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
        ("x-amz-credential", cred.as_str()),
        ("x-amz-date", date.as_str()),
        ("policy", policy_b64.as_str()),
        ("x-amz-signature", form_sig.as_str()),
    ];
    if !use_default {
        fields.push(("x-amz-server-side-encryption", "aws:kms"));
        fields.push(("x-amz-server-side-encryption-aws-kms-key-id", KMS_KEY_1));
    }
    let mut body = Vec::new();
    for (k, v) in fields {
        body.extend_from_slice(format!("--{}\r\nContent-Disposition: form-data; name=\"{}\"\r\n\r\n{}\r\n", boundary, k, v).as_bytes());
    }
    body.extend_from_slice(format!("--{}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"bar\"\r\n\r\nbar\r\n--{}--\r\n", boundary, boundary).as_bytes());

    let post_res = c
        .post(format!("http://{}/{}", host, bucket))
        .header("content-type", format!("multipart/form-data; boundary={}", boundary))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(post_res.status(), StatusCode::NO_CONTENT);

    let get_res = c
        .get(format!("http://{}/{}/foo.txt", host, bucket))
        .header("x-amz-date", &date)
        .header("x-amz-content-sha256", &empty_hash)
        .header("authorization", sign_req("GET", &format!("/{}/foo.txt", bucket), "", &empty_hash))
        .send()
        .await
        .unwrap();
    assert_eq!(get_res.status(), StatusCode::OK);
    assert_eq!(get_res.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
    assert_eq!(get_res.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), KMS_KEY_1);
    assert_eq!(get_res.text().await.unwrap(), "bar");

    h.shutdown();
}

#[tokio::test]
async fn test_sse_kms_post_object_authenticated_request() {
    run_sigv4_post_kms_case("post-kms-exp", false).await;
}

#[tokio::test]
async fn test_sse_kms_default_post_object_authenticated_request() {
    run_sigv4_post_kms_case("post-kms-def", true).await;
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
async fn sse_kms_keys_file_cli_parsing() {
    let k1 = [0x11u8; 32];
    let k2 = [0x22u8; 32];
    let k1_hex: String = k1.iter().map(|b| format!("{:02x}", b)).collect();
    let k2_b64 = base64_encode(&k2);
    let toml_text = format!("[keys]\n\"testkey-1\" = \"{}\"\n\"testkey-2\" = \"{}\"\n", k1_hex, k2_b64);

    let parsed = SseKmsStore::parse_toml(toml_text.as_bytes()).unwrap();
    assert_eq!(parsed.len(), 2);
    assert!(!format!("{:?}", parsed).contains(&k1_hex));
    let empty_err = SseKmsStore::parse_toml(b"[keys]\n").expect_err("empty KMS key map must fail");
    assert!(empty_err.to_lowercase().contains("at least one") || !empty_err.is_empty());
    let short_err = SseKmsStore::parse_toml(b"[keys]\n\"bad\" = \"too-short\"\n").expect_err("short KMS key must fail");
    assert!(short_err.contains("bad"), "{}", short_err);

    let dir = temp_dir("cli_kms");
    let _g = DirGuard(dir.clone());
    let keys_path = dir.join("kms-keys.toml");
    std::fs::write(&keys_path, toml_text.as_bytes()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&keys_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let (_child, port, lines) = spawn_awanfs_cli(&dir, &["--sse-kms-keys-file", keys_path.to_str().unwrap()]);
    assert!(lines.iter().any(|l| l.contains("SSE-KMS keys: loaded (2 keys)")), "startup lines: {:?}", lines);

    let c = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", port);
    assert_eq!(c.put(format!("{}/cli-kms", base)).send().await.unwrap().status(), StatusCode::OK);
    for kid in [KMS_KEY_1, KMS_KEY_2] {
        let put = c
            .put(format!("{}/cli-kms/{}", base, kid))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, kid)
            .body(format!("payload-{}", kid))
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);
        let get = c.get(format!("{}/cli-kms/{}", base, kid)).send().await.unwrap();
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(get.headers().get(HDR_SSE).unwrap().to_str().unwrap(), "aws:kms");
        assert_eq!(get.headers().get(HDR_SSE_KMS_KEY_ID).unwrap().to_str().unwrap(), kid);
        assert_eq!(get.text().await.unwrap(), format!("payload-{}", kid));
    }
}
