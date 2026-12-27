//! Security tests for Issue #881 (F58, F59):
//! - F58: `AWE2` 64-bit random `part_prefix` + per-part HKDF-SHA256 subkey eliminating the 32-bit
//!   multipart nonce birthday bound under a shared DEK.
//! - F59: Full `(bucket_id, key, version_id, part_number, hdr_prefix)` AAD binding in `TAG_SSE v3`
//!   wrapped-DEK / SSE-C verifier MAC and `AWE2` chunk AAD so relocating needles, payloads, or
//!   staged multipart `part_NNNNN.dat` files across objects/versions/parts or tampering 1 bit in
//!   `hdr_prefix` fails closed without returning plaintext.

use reqwest::StatusCode;
use s3_server::attrs::TAG_SSE;
use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig, ServerHandle};
use s3_server::sse::{SseKmsStore, SseMasterKey, HDR_SSE, HDR_SSE_C_ALGO, HDR_SSE_C_KEY, HDR_SSE_C_KEY_MD5, HDR_SSE_KMS_KEY_ID};
use s3_server::{split_offset, S3ServiceState, NEEDLE_MAGIC, SECTOR_SIZE};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MASTER_KEY: [u8; 32] = [0x17; 32];
const KMS_KEY_RAW: [u8; 32] = [0x31; 32];
const KMS_KEY_ID: &str = "kms-awe2-key-1";
const SSEC_KEY_B64: &str = "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=";
const SSEC_MD5_B64: &str = "DWygnHRtgiJ77HCm+1rvHw==";

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_awe2_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn kms_store() -> SseKmsStore {
    let mut m = BTreeMap::new();
    m.insert(KMS_KEY_ID.to_string(), SseMasterKey::from_raw(KMS_KEY_RAW));
    SseKmsStore::from_map(m)
}

async fn start_server(dir: &Path) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let mut st = S3ServiceState::try_with_data_dir(dir).unwrap();
    st.sse_master_key = Some(Arc::new(SseMasterKey::from_raw(MASTER_KEY)));
    st.sse_kms_store = Some(Arc::new(kms_store()));
    st.multipart
        .enforce_min_part_size
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let state = Arc::new(st);
    let cfg = ReactorConfig {
        allow_ssec_over_http: true,
        ..Default::default()
    };
    let handle = start_s3_reactor_with_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&state), cfg)
        .await
        .unwrap();
    (format!("http://{}", handle.local_addr), handle, state)
}

async fn stop_server(h: ServerHandle, state: Arc<S3ServiceState>) {
    assert!(h.shutdown_gracefully(Duration::from_secs(30)).await);
    state.sync_all_volumes().unwrap();
    drop(state);
}

fn xml_field(xml: &str, tag: &str) -> String {
    let open = format!("<{}>", tag);
    let start = xml.find(&open).unwrap_or_else(|| panic!("no <{}> in {}", tag, xml)) + open.len();
    xml[start..start + xml[start..].find('<').unwrap()].to_string()
}

fn header_str(res: &reqwest::Response, name: &str) -> String {
    res.headers()
        .get(name)
        .unwrap_or_else(|| panic!("missing header {}", name))
        .to_str()
        .unwrap()
        .to_string()
}

/// Appends a relocated copy of an existing needle from `vol_path` at `src_local` to the end of
/// `vol_path`, rewriting `(bucket_id, key, created_at_ns)` with valid CRC32Cs and deleting `.idx`
/// so recovery replays the forged needle cleanly.
fn append_relocated_needle(
    vol_path: &Path,
    idx_path: &Path,
    src_local: u64,
    new_bucket_id: u16,
    new_key: &str,
    new_created_at_ns: Option<u64>,
) {
    let mut vol = std::fs::read(vol_path).unwrap();
    let base = src_local as usize;
    let magic = u32::from_le_bytes(vol[base..base + 4].try_into().unwrap());
    assert_eq!(magic, NEEDLE_MAGIC);
    let old_key_len = u16::from_le_bytes(vol[base + 16..base + 18].try_into().unwrap()) as usize;
    let attrs_len = u16::from_le_bytes(vol[base + 18..base + 20].try_into().unwrap()) as usize;
    let payload_len = u64::from_le_bytes(vol[base + 28..base + 36].try_into().unwrap()) as usize;
    let old_created_at = u64::from_le_bytes(vol[base + 36..base + 44].try_into().unwrap());

    let attrs = vol[base + 64 + old_key_len..base + 64 + old_key_len + attrs_len].to_vec();
    let payload = vol[base + 64 + old_key_len + attrs_len..base + 64 + old_key_len + attrs_len + payload_len].to_vec();

    let mut hdr = [0u8; 64];
    hdr.copy_from_slice(&vol[base..base + 64]);
    hdr[14..16].copy_from_slice(&new_bucket_id.to_le_bytes());
    hdr[16..18].copy_from_slice(&(new_key.len() as u16).to_le_bytes());
    hdr[20..28].copy_from_slice(&xxhash_rust::xxh3::xxh3_64(new_key.as_bytes()).to_le_bytes());
    let created = new_created_at_ns.unwrap_or(old_created_at);
    hdr[36..44].copy_from_slice(&created.to_le_bytes());
    hdr[8..12].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    let hcrc = crc32c::crc32c(&hdr[8..64]);
    hdr[4..8].copy_from_slice(&hcrc.to_le_bytes());

    let mut needle = Vec::new();
    needle.extend_from_slice(&hdr);
    needle.extend_from_slice(new_key.as_bytes());
    needle.extend_from_slice(&attrs);
    needle.extend_from_slice(&payload);
    let padded = needle.len().div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
    needle.resize(padded, 0);

    vol.extend_from_slice(&needle);
    std::fs::write(vol_path, vol).unwrap();
    let _ = std::fs::remove_file(idx_path);
}

/// F59 E2E relocation test: relocating an encrypted needle on disk to a different bucket, key, or
/// version_id (with valid needle CRCs) MUST fail decryption closed on restart and NEVER leak
/// plaintext.
#[tokio::test]
async fn e2e_needle_relocation_across_bucket_key_and_version_fails_closed() {
    let dir = temp_dir("relocate_needle");
    let _guard = DirGuard(dir.clone());
    let c = reqwest::Client::new();
    let secret = b"TOP-SECRET-AWE2-RELOCATION-CANARY-DO-NOT-LEAK-0123456789abcdef";

    let (b_a, b_b, b_ver, loc_s3, loc_kms, loc_ssec, loc_v1, v1_ts, v2_ts) = {
        let (url, h, st) = start_server(&dir).await;
        for b in ["bkt-src", "bkt-dst", "bkt-ver"] {
            assert_eq!(c.put(format!("{}/{}", url, b)).send().await.unwrap().status(), StatusCode::OK);
        }
        assert_eq!(
            c.put(format!("{}/bkt-ver?versioning", url))
                .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // SSE-S3 single-part
        assert_eq!(
            c.put(format!("{}/bkt-src/obj-s3", url))
                .header(HDR_SSE, "AES256")
                .body(secret.to_vec())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // SSE-KMS single-part
        assert_eq!(
            c.put(format!("{}/bkt-src/obj-kms", url))
                .header(HDR_SSE, "aws:kms")
                .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_ID)
                .body(secret.to_vec())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // SSE-C single-part
        assert_eq!(
            c.put(format!("{}/bkt-src/obj-ssec", url))
                .header(HDR_SSE_C_ALGO, "AES256")
                .header(HDR_SSE_C_KEY, SSEC_KEY_B64)
                .header(HDR_SSE_C_KEY_MD5, SSEC_MD5_B64)
                .body(secret.to_vec())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // Versioned SSE-S3 (v1)
        let r1 = c
            .put(format!("{}/bkt-ver/vdoc", url))
            .header(HDR_SSE, "AES256")
            .body(secret.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        let v1_str = header_str(&r1, "x-amz-version-id");
        let v1_ts = u64::from_str_radix(&v1_str, 16).unwrap();
        let v2_ts = v1_ts + 1_000_000;

        let b_a = st.engine.read().lookup_bucket("bkt-src").unwrap();
        let b_b = st.engine.read().lookup_bucket("bkt-dst").unwrap();
        let b_ver = st.engine.read().lookup_bucket("bkt-ver").unwrap();
        let m_s3 = st.engine.read().get_object(b_a, b"obj-s3").unwrap();
        let m_kms = st.engine.read().get_object(b_a, b"obj-kms").unwrap();
        let m_ssec = st.engine.read().get_object(b_a, b"obj-ssec").unwrap();
        let m_v1 = st.engine.read().get_object(b_ver, b"vdoc").unwrap();

        // Verify stored TAG_SSE is v3 and payload magic is AWE2
        for (k, m) in [("obj-s3", m_s3), ("obj-kms", m_kms), ("obj-ssec", m_ssec)] {
            let view = st
                .object_view_for(b_a, k, 0, m.vol_offset, s3_server::unpack_flags(m.bucket_flags))
                .unwrap();
            let raw_sse = view.attrs.get(TAG_SSE).expect("TAG_SSE must be present");
            assert_eq!(raw_sse[0], 3, "{} must write TAG_SSE v3", k);
        }

        stop_server(h, st).await;
        (b_a, b_b, b_ver, m_s3.vol_offset, m_kms.vol_offset, m_ssec.vol_offset, m_v1.vol_offset, v1_ts, v2_ts)
    };

    let (vid, local_s3) = split_offset(loc_s3);
    let (_, local_kms) = split_offset(loc_kms);
    let (_, local_ssec) = split_offset(loc_ssec);
    let (_, local_v1) = split_offset(loc_v1);
    let vol_path = dir.join(format!("volume_{:04}.dat", vid));
    let idx_path = dir.join(format!("volume_{:04}.idx", vid));

    // Confirm on-disk payload magic is AWE2 (20-byte header)
    {
        let vol = std::fs::read(&vol_path).unwrap();
        let base = local_s3 as usize;
        let klen = u16::from_le_bytes(vol[base + 16..base + 18].try_into().unwrap()) as usize;
        let alen = u16::from_le_bytes(vol[base + 18..base + 20].try_into().unwrap()) as usize;
        let pstart = base + 64 + klen + alen;
        assert_eq!(&vol[pstart..pstart + 4], b"AWE2", "stored payload must use AWE2 framing");
    }

    // Forge relocated needles with valid CRC32Cs:
    // 1) Cross-bucket: bkt-src/obj-s3 -> bkt-dst/obj-s3
    append_relocated_needle(&vol_path, &idx_path, local_s3, b_b as u16, "obj-s3", None);
    // 2) Cross-key (same bucket): bkt-src/obj-s3 -> bkt-src/stolen-s3
    append_relocated_needle(&vol_path, &idx_path, local_s3, b_a as u16, "stolen-s3", None);
    // 3) Cross-key KMS: bkt-src/obj-kms -> bkt-src/stolen-kms
    append_relocated_needle(&vol_path, &idx_path, local_kms, b_a as u16, "stolen-kms", None);
    // 4) Cross-key SSE-C: bkt-src/obj-ssec -> bkt-src/stolen-ssec
    append_relocated_needle(&vol_path, &idx_path, local_ssec, b_a as u16, "stolen-ssec", None);
    // 5) Cross-version (same bucket & key): bkt-ver/vdoc@v1 -> bkt-ver/vdoc@v2
    append_relocated_needle(&vol_path, &idx_path, local_v1, b_ver as u16, "vdoc", Some(v2_ts));

    let (url, h, st) = start_server(&dir).await;

    // Originals must STILL read cleanly!
    for (u, ssec) in [
        (format!("{}/bkt-src/obj-s3", url), false),
        (format!("{}/bkt-src/obj-kms", url), false),
        (format!("{}/bkt-src/obj-ssec", url), true),
        (format!("{}/bkt-ver/vdoc?versionId={:016x}", url, v1_ts), false),
    ] {
        let mut req = c.get(&u);
        if ssec {
            req = req
                .header(HDR_SSE_C_ALGO, "AES256")
                .header(HDR_SSE_C_KEY, SSEC_KEY_B64)
                .header(HDR_SSE_C_KEY_MD5, SSEC_MD5_B64);
        }
        let r = req.send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK, "original {} must still read", u);
        assert_eq!(r.bytes().await.unwrap().as_ref(), secret);
    }

    // Relocated copies MUST ALL FAIL CLOSED and NEVER return plaintext!
    for (label, u, ssec, range) in [
        ("cross-bucket SSE-S3", format!("{}/bkt-dst/obj-s3", url), false, false),
        ("cross-bucket SSE-S3 Range", format!("{}/bkt-dst/obj-s3", url), false, true),
        ("cross-key SSE-S3", format!("{}/bkt-src/stolen-s3", url), false, false),
        ("cross-key SSE-KMS", format!("{}/bkt-src/stolen-kms", url), false, false),
        ("cross-key SSE-C", format!("{}/bkt-src/stolen-ssec", url), true, false),
        ("cross-version SSE-S3", format!("{}/bkt-ver/vdoc?versionId={:016x}", url, v2_ts), false, false),
        ("cross-version SSE-S3 Range", format!("{}/bkt-ver/vdoc?versionId={:016x}", url, v2_ts), false, true),
    ] {
        let mut req = c.get(&u);
        if ssec {
            req = req
                .header(HDR_SSE_C_ALGO, "AES256")
                .header(HDR_SSE_C_KEY, SSEC_KEY_B64)
                .header(HDR_SSE_C_KEY_MD5, SSEC_MD5_B64);
        }
        if range {
            req = req.header("Range", "bytes=0-15");
        }
        let r = req.send().await.unwrap();
        assert!(
            r.status() == StatusCode::INTERNAL_SERVER_ERROR || r.status() == StatusCode::BAD_REQUEST,
            "{}: relocated needle must fail closed (got {})",
            label,
            r.status()
        );
        let body = r.bytes().await.unwrap();
        assert!(
            !body.windows(16).any(|w| w == &secret[..16]),
            "{}: plaintext leaked in error response!",
            label
        );
    }

    stop_server(h, st).await;
}

/// F58 + F59 multipart test: verifies 64-bit random `hdr_prefix` uniqueness across retries and
/// `UploadPartCopy`, and proves swapping `part_NNNNN.dat` across part numbers / objects or flipping
/// 1 bit in `hdr_prefix` fails decryption closed across GET, Range GET, and `?partNumber=`.
#[tokio::test]
async fn e2e_multipart_awe2_64bit_prefix_uniqueness_and_part_tamper_relocation_fail_closed() {
    let dir = temp_dir("mpu_awe2");
    let _guard = DirGuard(dir.clone());
    let c = reqwest::Client::new();
    let (url, h, st) = start_server(&dir).await;

    assert_eq!(c.put(format!("{}/mp-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    // Source object for UploadPartCopy
    let src_plain: Vec<u8> = (0..70_000usize).map(|i| ((i * 29 + 7) % 251) as u8).collect();
    assert_eq!(
        c.put(format!("{}/mp-bkt/src-copy", url))
            .header(HDR_SSE, "AES256")
            .body(src_plain.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Create multipart upload and retry part 1 16 times + UploadPartCopy 4 times to verify unique
    // 64-bit hdr_prefix and distinct ciphertext on every attempt.
    let init = c
        .post(format!("{}/mp-bkt/obj-a?uploads", url))
        .header(HDR_SSE, "AES256")
        .send()
        .await
        .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    let uid_a = xml_field(&init.text().await.unwrap(), "UploadId");

    let part_plain_1: Vec<u8> = (0..70_000usize).map(|i| ((i * 17 + 3) % 251) as u8).collect();
    let part_plain_2: Vec<u8> = (0..70_000usize).map(|i| ((i * 23 + 11) % 251) as u8).collect();
    let part_file_1 = dir.join(".staging").join(&uid_a).join("part_00001.dat");
    let mut seen_prefixes: HashSet<[u8; 8]> = HashSet::new();
    let mut seen_ct_heads: HashSet<Vec<u8>> = HashSet::new();
    let mut etag1 = String::new();

    for attempt in 0..16 {
        let r = c
            .put(format!("{}/mp-bkt/obj-a?partNumber=1&uploadId={}", url, uid_a))
            .body(part_plain_1.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        etag1 = header_str(&r, "etag");

        let raw = std::fs::read(&part_file_1).unwrap();
        assert_eq!(&raw[0..4], b"AWE2", "attempt {}: part must use AWE2 magic", attempt);
        let plen = u64::from_le_bytes(raw[4..12].try_into().unwrap());
        assert_eq!(plen, part_plain_1.len() as u64);
        let prefix: [u8; 8] = raw[12..20].try_into().unwrap();
        assert!(seen_prefixes.insert(prefix), "attempt {}: duplicate 64-bit hdr_prefix", attempt);
        assert!(seen_ct_heads.insert(raw[20..52].to_vec()), "attempt {}: duplicate ciphertext", attempt);
    }

    // UploadPartCopy retries for part 2
    let part_file_2 = dir.join(".staging").join(&uid_a).join("part_00002.dat");
    for attempt in 0..4 {
        let r = c
            .put(format!("{}/mp-bkt/obj-a?partNumber=2&uploadId={}", url, uid_a))
            .header("x-amz-copy-source", "/mp-bkt/src-copy")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let xml = r.text().await.unwrap();
        assert!(!xml_field(&xml, "ETag").is_empty());
        let raw = std::fs::read(&part_file_2).unwrap();
        assert_eq!(&raw[0..4], b"AWE2", "copy attempt {}: part must use AWE2 magic", attempt);
        let prefix: [u8; 8] = raw[12..20].try_into().unwrap();
        assert!(seen_prefixes.insert(prefix), "copy attempt {}: duplicate 64-bit hdr_prefix", attempt);
    }
    // Overwrite part 2 with part_plain_2 so we have distinct known content for part 1 vs part 2
    let r2 = c
        .put(format!("{}/mp-bkt/obj-a?partNumber=2&uploadId={}", url, uid_a))
        .body(part_plain_2.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let etag2 = header_str(&r2, "etag");

    let done_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        etag1, etag2
    );
    assert_eq!(
        c.post(format!("{}/mp-bkt/obj-a?uploadId={}", url, uid_a))
            .body(done_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Baseline GET, Range GET across part boundary, and ?partNumber=1/2 succeed
    let mut expected_all = part_plain_1.clone();
    expected_all.extend_from_slice(&part_plain_2);
    let g = c.get(format!("{}/mp-bkt/obj-a", url)).send().await.unwrap();
    assert_eq!(g.status(), StatusCode::OK);
    assert_eq!(g.bytes().await.unwrap().as_ref(), expected_all.as_slice());

    let gr = c
        .get(format!("{}/mp-bkt/obj-a", url))
        .header("Range", "bytes=65530-70010")
        .send()
        .await
        .unwrap();
    assert_eq!(gr.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(gr.bytes().await.unwrap().as_ref(), &expected_all[65530..=70010]);

    let gp1 = c.get(format!("{}/mp-bkt/obj-a?partNumber=1", url)).send().await.unwrap();
    assert_eq!(gp1.status(), StatusCode::OK);
    assert_eq!(gp1.bytes().await.unwrap().as_ref(), part_plain_1.as_slice());

    let orig_p1 = std::fs::read(&part_file_1).unwrap();
    let orig_p2 = std::fs::read(&part_file_2).unwrap();

    // Attack 1: flip 1 bit in hdr_prefix (byte 15 inside bytes 12..20) of part_00001.dat
    let mut bad_prefix = orig_p1.clone();
    bad_prefix[15] ^= 0x01;
    std::fs::write(&part_file_1, &bad_prefix).unwrap();
    for u in [
        format!("{}/mp-bkt/obj-a", url),
        format!("{}/mp-bkt/obj-a?partNumber=1", url),
    ] {
        let r = c.get(&u).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "1-bit hdr_prefix flip must fail closed on {}", u);
        let body = r.bytes().await.unwrap();
        assert!(!body.windows(32).any(|w| w == &part_plain_1[..32]), "plaintext leaked on hdr_prefix tamper");
    }
    let r_rng = c
        .get(format!("{}/mp-bkt/obj-a", url))
        .header("Range", "bytes=0-100")
        .send()
        .await
        .unwrap();
    assert_eq!(r_rng.status(), StatusCode::INTERNAL_SERVER_ERROR, "1-bit hdr_prefix flip must fail Range GET");

    // Attack 2: swap part_00001.dat and part_00002.dat (same upload DEK, identical size, swapped part_number!)
    std::fs::write(&part_file_1, &orig_p2).unwrap();
    std::fs::write(&part_file_2, &orig_p1).unwrap();
    for u in [
        format!("{}/mp-bkt/obj-a", url),
        format!("{}/mp-bkt/obj-a?partNumber=1", url),
        format!("{}/mp-bkt/obj-a?partNumber=2", url),
    ] {
        let r = c.get(&u).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR, "swapped part files must fail closed on {}", u);
        let body = r.bytes().await.unwrap();
        assert!(!body.windows(32).any(|w| w == &part_plain_1[..32]));
        assert!(!body.windows(32).any(|w| w == &part_plain_2[..32]));
    }

    // Restore part files and verify recovery succeeds again
    std::fs::write(&part_file_1, &orig_p1).unwrap();
    std::fs::write(&part_file_2, &orig_p2).unwrap();
    let g_ok = c.get(format!("{}/mp-bkt/obj-a", url)).send().await.unwrap();
    assert_eq!(g_ok.status(), StatusCode::OK);
    assert_eq!(g_ok.bytes().await.unwrap().as_ref(), expected_all.as_slice());

    stop_server(h, st).await;
}

/// F59 E2E streamed PUT (> 4 MiB, including > 4 KiB attrs spilling past sector 0!) and streamed
/// CopyObject on a versioned bucket: verifies `NeedleWriter::update_attrs` re-binds `TAG_SSE v3`
/// to the committed `version_id`, survives restart + Range GET, and rejects cross-version needle
/// relocation.
#[tokio::test]
async fn e2e_streamed_put_with_sector_spill_attrs_and_streamed_copy_versioned_relocation() {
    let dir = temp_dir("streamed_put_awe2");
    let _guard = DirGuard(dir.clone());
    let c = reqwest::Client::new();
    let large_len = (s3_server::STREAM_PUT_MIN as usize) + 70_000;
    let payload: Vec<u8> = (0..large_len).map(|i| ((i * 19 + 5) % 251) as u8).collect();
    // 4.5 KiB SSE-KMS encryption context (within 8 KiB KMS limit) + 1 KiB x-amz-meta header forces
    // TAG_SSE v3 itself to spill past sector 0 (4096 B) into already-flushed sector 1 on disk!
    let big_meta_val = "M".repeat(1000);
    let big_kms_ctx_json = format!(r#"{{"pad":"{}"}}"#, "K".repeat(4500));
    let big_kms_ctx_b64 = s3_server::bucket_config::base64_encode(big_kms_ctx_json.as_bytes());

    let (b_ver, v1_loc, v1_ts, v2_ts) = {
        let (url, h, st) = start_server(&dir).await;
        assert_eq!(c.put(format!("{}/v-stream", url)).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            c.put(format!("{}/v-stream?versioning", url))
                .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let r = c
            .put(format!("{}/v-stream/big-kms", url))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_ID)
            .header(s3_server::sse::HDR_SSE_KMS_CONTEXT, &big_kms_ctx_b64)
            .header("x-amz-meta-pad1", &big_meta_val)
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let v1_str = header_str(&r, "x-amz-version-id");
        let v1_ts = u64::from_str_radix(&v1_str, 16).unwrap();

        // Streamed CopyObject (> 4 MiB) of SSE-KMS AWE2 -> SSE-S3 AWE2 on versioned bucket
        let cp = c
            .put(format!("{}/v-stream/big-s3-copy", url))
            .header("x-amz-copy-source", format!("/v-stream/big-kms?versionId={}", v1_str))
            .header(HDR_SSE, "AES256")
            .send()
            .await
            .unwrap();
        assert_eq!(cp.status(), StatusCode::OK);

        // Verify both objects read back cleanly (full & Range GET)
        let g1 = c
            .get(format!("{}/v-stream/big-kms?versionId={}", url, v1_str))
            .header("Range", "bytes=65530-131080")
            .send()
            .await
            .unwrap();
        assert_eq!(g1.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(g1.bytes().await.unwrap().as_ref(), &payload[65530..=131080]);

        let g2 = c.get(format!("{}/v-stream/big-s3-copy", url)).send().await.unwrap();
        assert_eq!(g2.status(), StatusCode::OK);
        assert_eq!(g2.bytes().await.unwrap().as_ref(), payload.as_slice());

        let b_ver = st.engine.read().lookup_bucket("v-stream").unwrap();
        let m1 = st.engine.read().get_object(b_ver, b"big-kms").unwrap();
        stop_server(h, st).await;
        (b_ver, m1.vol_offset, v1_ts, v1_ts + 2_000_000)
    };

    // Relocate the streamed PUT needle to a forged newer version_id (v2_ts)
    let (vid, local) = split_offset(v1_loc);
    append_relocated_needle(
        &dir.join(format!("volume_{:04}.dat", vid)),
        &dir.join(format!("volume_{:04}.idx", vid)),
        local,
        b_ver as u16,
        "big-kms",
        Some(v2_ts),
    );

    let (url, h, st) = start_server(&dir).await;
    // Original v1 survives restart with exact payload & metadata!
    let ok_v1 = c
        .get(format!("{}/v-stream/big-kms?versionId={:016x}", url, v1_ts))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_v1.status(), StatusCode::OK);
    assert_eq!(header_str(&ok_v1, "x-amz-meta-pad1"), big_meta_val);
    assert_eq!(ok_v1.bytes().await.unwrap().as_ref(), payload.as_slice());

    // Streamed CopyObject survives restart!
    let ok_cp = c.get(format!("{}/v-stream/big-s3-copy", url)).send().await.unwrap();
    assert_eq!(ok_cp.status(), StatusCode::OK);
    assert_eq!(ok_cp.bytes().await.unwrap().as_ref(), payload.as_slice());

    // Relocated v2 MUST fail closed!
    let bad_v2 = c
        .get(format!("{}/v-stream/big-kms?versionId={:016x}", url, v2_ts))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_v2.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let err_body = bad_v2.bytes().await.unwrap();
    assert!(!err_body.windows(32).any(|w| w == &payload[..32]));

    stop_server(h, st).await;
}

/// F59 multipart cross-object part relocation, AWE1 downgrade refusal, and versioned multipart
/// manifest relocation test.
#[tokio::test]
async fn e2e_multipart_cross_object_relocation_downgrade_and_versioned_manifest_relocation() {
    let dir = temp_dir("mpu_cross_reloc");
    let _guard = DirGuard(dir.clone());
    let c = reqwest::Client::new();
    let p_a: Vec<u8> = (0..70_000usize).map(|i| ((i * 13 + 9) % 251) as u8).collect();
    let p_b: Vec<u8> = (0..70_000usize).map(|i| ((i * 37 + 1) % 251) as u8).collect();

    let (b_v, m_v1_loc, v1_ts, v2_ts, pfile_a, pfile_b) = {
        let (url, h, st) = start_server(&dir).await;
        assert_eq!(c.put(format!("{}/mp-v", url)).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            c.put(format!("{}/mp-v?versioning", url))
                .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let complete_one = |key: &str, body: Vec<u8>| {
            let c = c.clone();
            let url = url.clone();
            let key = key.to_string();
            async move {
                let init = c
                    .post(format!("{}/mp-v/{}?uploads", url, key))
                    .header(HDR_SSE, "aws:kms")
                    .header(HDR_SSE_KMS_KEY_ID, KMS_KEY_ID)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(init.status(), StatusCode::OK);
                let uid = xml_field(&init.text().await.unwrap(), "UploadId");
                let up = c
                    .put(format!("{}/mp-v/{}?partNumber=1&uploadId={}", url, key, uid))
                    .body(body)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(up.status(), StatusCode::OK);
                let et = header_str(&up, "etag");
                let done = format!(
                    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
                    et
                );
                let comp = c
                    .post(format!("{}/mp-v/{}?uploadId={}", url, key, uid))
                    .body(done)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(comp.status(), StatusCode::OK);
                let vid_str = header_str(&comp, "x-amz-version-id");
                (uid, u64::from_str_radix(&vid_str, 16).unwrap())
            }
        };

        let (uid_a, v1_ts) = complete_one("obj-a", p_a.clone()).await;
        let (uid_b, _vb_ts) = complete_one("obj-b", p_b.clone()).await;
        let pfile_a = dir.join(".staging").join(&uid_a).join("part_00001.dat");
        let pfile_b = dir.join(".staging").join(&uid_b).join("part_00001.dat");

        // Cross-object part relocation: copy obj-a's part_00001.dat into obj-b!
        let orig_b = std::fs::read(&pfile_b).unwrap();
        let bytes_a = std::fs::read(&pfile_a).unwrap();
        std::fs::write(&pfile_b, &bytes_a).unwrap();
        let r_reloc = c.get(format!("{}/mp-v/obj-b", url)).send().await.unwrap();
        assert_eq!(r_reloc.status(), StatusCode::INTERNAL_SERVER_ERROR, "cross-object part relocation must fail closed");
        let reloc_body = r_reloc.bytes().await.unwrap();
        assert!(!reloc_body.windows(32).any(|w| w == &p_a[..32]));

        // Downgrade attack: overwrite obj-b's part_00001.dat with AWE1 magic bytes!
        let mut downgraded = orig_b.clone();
        downgraded[0..4].copy_from_slice(b"AWE1");
        std::fs::write(&pfile_b, &downgraded).unwrap();
        let r_down = c.get(format!("{}/mp-v/obj-b", url)).send().await.unwrap();
        assert_eq!(r_down.status(), StatusCode::INTERNAL_SERVER_ERROR, "AWE1 downgrade on TAG_SSE v3 must fail closed");

        // Restore obj-b
        std::fs::write(&pfile_b, &orig_b).unwrap();

        let b_v = st.engine.read().lookup_bucket("mp-v").unwrap();
        let m_a = st.engine.read().get_object(b_v, b"obj-a").unwrap();
        stop_server(h, st).await;
        (b_v, m_a.vol_offset, v1_ts, v1_ts + 3_000_000, pfile_a, pfile_b)
    };
    let _ = (pfile_a, pfile_b);

    // Relocate versioned multipart manifest needle of obj-a@v1 to forged version v2_ts
    let (vid, local) = split_offset(m_v1_loc);
    append_relocated_needle(
        &dir.join(format!("volume_{:04}.dat", vid)),
        &dir.join(format!("volume_{:04}.idx", vid)),
        local,
        b_v as u16,
        "obj-a",
        Some(v2_ts),
    );

    let (url, h, st) = start_server(&dir).await;
    // Original v1 still reads!
    let ok_v1 = c
        .get(format!("{}/mp-v/obj-a?versionId={:016x}", url, v1_ts))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_v1.status(), StatusCode::OK);
    assert_eq!(ok_v1.bytes().await.unwrap().as_ref(), p_a.as_slice());

    // Relocated manifest v2 MUST fail closed (TAG_SSE v3 wrapped DEK binds final version_id)!
    let bad_v2 = c
        .get(format!("{}/mp-v/obj-a?versionId={:016x}", url, v2_ts))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_v2.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = bad_v2.bytes().await.unwrap();
    assert!(!body.windows(32).any(|w| w == &p_a[..32]));

    stop_server(h, st).await;
}

/// Legacy `format-3` (`AWE1` / `TAG_SSE v2`) read-compatibility + Range GET + `?partNumber=` +
/// CopyObject upgrade + `format-3` -> `format-4` rollover without modifying `format-3` volume bytes.
#[tokio::test]
async fn legacy_format3_awe1_reads_range_copy_and_rolls_over_to_format4_without_mutating_format3() {
    let fixture_data = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../tests/fixtures/data-dirs/format-3/data");
    assert!(fixture_data.is_dir(), "committed format-3 fixture must exist");
    let dir = temp_dir("legacy_f3_rollover");
    let _guard = DirGuard(dir.clone());

    fn copy_recursive(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).unwrap();
        for e in std::fs::read_dir(src).unwrap() {
            let e = e.unwrap();
            let t = dst.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                copy_recursive(&e.path(), &t);
            } else {
                std::fs::copy(e.path(), &t).unwrap();
            }
        }
    }
    copy_recursive(&fixture_data, &dir);
    let vol1_path = dir.join("volume_0001.dat");
    let vol1_before = std::fs::read(&vol1_path).unwrap();
    assert_eq!(s3_server::volume::superblock_format(&vol1_before), 3);

    let c = reqwest::Client::new();
    let (url, h, st) = start_server(&dir).await;

    // 1. Read legacy AWE1 single-part SSE-S3 object (full + Range)
    let r_s = c.get(format!("{}/plain-bkt/secret.txt", url)).send().await.unwrap();
    assert_eq!(r_s.status(), StatusCode::OK);
    assert_eq!(header_str(&r_s, HDR_SSE), "AES256");
    let secret_bytes = r_s.bytes().await.unwrap();
    assert_eq!(secret_bytes.len(), 4000);

    let r_sr = c
        .get(format!("{}/plain-bkt/secret.txt", url))
        .header("Range", "bytes=100-355")
        .send()
        .await
        .unwrap();
    assert_eq!(r_sr.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r_sr.bytes().await.unwrap().as_ref(), &secret_bytes[100..=355]);

    // 2. Read legacy AWE1 multipart SSE-S3 object (full, cross-chunk + cross-part Range GET, ?partNumber=)
    let r_mp = c.get(format!("{}/plain-bkt/secret-mpu.bin", url)).send().await.unwrap();
    assert_eq!(r_mp.status(), StatusCode::OK);
    assert_eq!(header_str(&r_mp, HDR_SSE), "AES256");
    let mp_bytes = r_mp.bytes().await.unwrap();
    assert_eq!(mp_bytes.len(), 75_000);

    let r_mpr = c
        .get(format!("{}/plain-bkt/secret-mpu.bin", url))
        .header("Range", "bytes=65500-70500")
        .send()
        .await
        .unwrap();
    assert_eq!(r_mpr.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r_mpr.bytes().await.unwrap().as_ref(), &mp_bytes[65500..=70500]);

    let r_p2 = c
        .get(format!("{}/plain-bkt/secret-mpu.bin?partNumber=2", url))
        .send()
        .await
        .unwrap();
    assert_eq!(r_p2.status(), StatusCode::OK);
    assert_eq!(r_p2.bytes().await.unwrap().as_ref(), &mp_bytes[70_000..74_000]);

    // 3. Copy legacy AWE1 -> new AWE2 and write a brand-new AWE2 object
    let cp = c
        .put(format!("{}/plain-bkt/upgraded-secret.txt", url))
        .header("x-amz-copy-source", "/plain-bkt/secret.txt")
        .header(HDR_SSE, "AES256")
        .send()
        .await
        .unwrap();
    assert_eq!(cp.status(), StatusCode::OK);
    let new_awe2 = b"fresh AWE2 object rolling over from format-3 to format-4";
    assert_eq!(
        c.put(format!("{}/plain-bkt/new-awe2.txt", url))
            .header(HDR_SSE, "AES256")
            .body(new_awe2.to_vec())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Check that new writes went to format-4 volume_0002.dat, leaving format-3 volume_0001.dat untouched!
    stop_server(h, st).await;
    let vol1_after = std::fs::read(&vol1_path).unwrap();
    assert_eq!(vol1_after, vol1_before, "format-3 volume_0001.dat must not be modified in place");
    let vol2_path = dir.join("volume_0002.dat");
    let vol2_bytes = std::fs::read(&vol2_path).expect("format-4 volume_0002.dat must be created");
    assert_eq!(s3_server::volume::superblock_format(&vol2_bytes), 4);

    // 4. Restart and verify BOTH legacy AWE1 objects AND new AWE2 objects read cleanly!
    let (url, h, st) = start_server(&dir).await;
    assert_eq!(
        c.get(format!("{}/plain-bkt/secret.txt", url)).send().await.unwrap().bytes().await.unwrap().as_ref(),
        secret_bytes.as_ref()
    );
    assert_eq!(
        c.get(format!("{}/plain-bkt/secret-mpu.bin", url)).send().await.unwrap().bytes().await.unwrap().as_ref(),
        mp_bytes.as_ref()
    );
    assert_eq!(
        c.get(format!("{}/plain-bkt/upgraded-secret.txt", url)).send().await.unwrap().bytes().await.unwrap().as_ref(),
        secret_bytes.as_ref()
    );
    assert_eq!(
        c.get(format!("{}/plain-bkt/new-awe2.txt", url)).send().await.unwrap().bytes().await.unwrap().as_ref(),
        new_awe2.as_slice()
    );
    stop_server(h, st).await;
}

/// Verifies `TAG_SSE v3` flag tampering, `nonce_prefix` tampering, unsupported `provider_kind`,
/// `Awe2ChunkTransform` AAD enforcement, and 0-byte `AWE2` object relocation/tamper refusal.
#[test]
fn awe2_tag_sse_v3_flag_tamper_streaming_transform_and_zero_byte_relocation() {
    use s3_server::sse::{
        authorize_read_sse_with_context, decrypt_full_awe2, encrypt_full_awe2,
        stored_range_for_plaintext_awe2, Awe2ChunkTransform, SseAttr, SseDek, SseError, SseFormat,
        SseObjectContext, AWE2_HEADER_LEN, SSE_KMS_PROVIDER_HELPER_RPC,
    };
    use s3_server::stream_read::ChunkTransform;

    let master = SseMasterKey::from_raw(MASTER_KEY);
    let kms = kms_store();
    let ctx = SseObjectContext::new(11, "dir/item", 777);

    // 1. Flag and nonce_prefix tampering in TAG_SSE v3 SSE-S3 and SSE-KMS fails unwrap
    let (s3_attr, s3_dek) = SseAttr::new_sses3_v3(&master, &ctx, false, false, 100).unwrap();
    let mut bad_flag = s3_attr.clone();
    if let SseAttr::SseS3 { ref mut deferred_version, .. } = bad_flag {
        *deferred_version = true;
    }
    assert_eq!(
        authorize_read_sse_with_context(Some(&bad_flag), None, Some(&master), None, &ctx)
            .unwrap_err()
            .status,
        500
    );
    let mut bad_prefix = s3_attr.clone();
    if let SseAttr::SseS3 { ref mut nonce_prefix, .. } = bad_prefix {
        nonce_prefix[4] ^= 0x80;
    }
    assert_eq!(
        authorize_read_sse_with_context(Some(&bad_prefix), None, Some(&master), None, &ctx)
            .unwrap_err()
            .status,
        500
    );

    // 2. Unsupported external KMS provider_kind fails closed (500) before #899 wires external providers
    let (mut kms_attr, _kms_dek) =
        SseAttr::new_ssekms_v3(&kms, KMS_KEY_ID, r#"{"k":"v"}"#, &ctx, false, false, 100).unwrap();
    if let SseAttr::SseKms { ref mut provider_kind, .. } = kms_attr {
        *provider_kind = SSE_KMS_PROVIDER_HELPER_RPC;
    }
    let ext_enc = kms_attr.encode();
    assert_eq!(SseAttr::decode(&ext_enc).unwrap(), kms_attr);
    assert_eq!(
        authorize_read_sse_with_context(Some(&kms_attr), None, None, Some(&kms), &ctx)
            .unwrap_err()
            .status,
        500
    );

    // 3. 0-byte AWE2 payload relocation & hdr_prefix tamper
    let prefix = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];
    let (empty_ct, _) = encrypt_full_awe2(&s3_dek, &ctx, prefix, 0, &[]).unwrap();
    assert_eq!(empty_ct.len(), 36);
    assert_eq!(decrypt_full_awe2(&s3_dek, &ctx, Some(prefix), 0, 0, &empty_ct).unwrap(), Vec::<u8>::new());
    let wrong_ctx = SseObjectContext::new(11, "dir/other", 777);
    assert_eq!(
        decrypt_full_awe2(&s3_dek, &wrong_ctx, Some(prefix), 0, 0, &empty_ct).unwrap_err(),
        SseError::Corrupt("AES-256-GCM authentication failed")
    );
    let mut empty_bad_p = empty_ct.clone();
    empty_bad_p[19] ^= 0x01;
    assert_eq!(
        decrypt_full_awe2(&s3_dek, &ctx, None, 0, 0, &empty_bad_p).unwrap_err(),
        SseError::Corrupt("AES-256-GCM authentication failed")
    );

    // 4. Streaming Awe2ChunkTransform rejects wrong object context and flipped hdr_prefix
    let multi_plain: Vec<u8> = (0..140_000usize).map(|i| (i % 251) as u8).collect();
    let dek = SseDek::from_raw([0x99u8; 32]);
    let (ct, _) = encrypt_full_awe2(&dek, &ctx, prefix, 3, &multi_plain).unwrap();
    let (_fc, s_off, s_len) = stored_range_for_plaintext_awe2(multi_plain.len() as u64, 65_500, 1000).unwrap();
    let chunk_slice = ct[s_off as usize..(s_off + s_len) as usize].to_vec();

    let good_xform =
        Awe2ChunkTransform::new(&dek, ctx.to_owned_ctx(), prefix, 3, multi_plain.len() as u64, 65_500, 1000).unwrap();
    let dec_range = good_xform.transform(0, chunk_slice.clone().into()).unwrap();
    assert_eq!(dec_range.as_ref(), &multi_plain[65_500..66_500]);

    let bad_xform =
        Awe2ChunkTransform::new(&dek, wrong_ctx.to_owned_ctx(), prefix, 3, multi_plain.len() as u64, 65_500, 1000)
            .unwrap();
    let err_msg = bad_xform.transform(0, chunk_slice.clone().into()).unwrap_err();
    assert!(err_msg.contains("AES-256-GCM authentication failed"), "got: {}", err_msg);

    let mut bad_p = prefix;
    bad_p[0] ^= 0x01;
    let bad_p_xform =
        Awe2ChunkTransform::new(&dek, ctx.to_owned_ctx(), bad_p, 3, multi_plain.len() as u64, 65_500, 1000).unwrap();
    let err_p = bad_p_xform.transform(0, chunk_slice.into()).unwrap_err();
    assert!(err_p.contains("AES-256-GCM authentication failed"), "got: {}", err_p);
    let _ = (SseFormat::V3Awe2, AWE2_HEADER_LEN);
}
