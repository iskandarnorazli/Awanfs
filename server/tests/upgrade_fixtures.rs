//! #653: writes the committed data-directory fixtures in `tests/fixtures/data-dirs/`. Run by
//! hand (it is `#[ignore]`d), on Linux, and commit what it writes:
//!
//!     cargo test --locked --manifest-path server/Cargo.toml --test upgrade_fixtures -- --ignored --nocapture
//!
//! - `format-3/`: written by this server (the current `FORMAT_VERSION`) through its S3 API.
//! - `format-1/` and `format-2/`: built byte by byte from `FORMAT.md`, because the server writes
//!   only the current format. A format 2 volume without compressed or versioned needles is the
//!   format 1 layout with 2 in the superblock's version field (`FORMAT.md`, table of versions).
//!
//! Each directory holds `data/` (the data directory), `expected.json` (what every object reads
//! back as) and, for format 3, `master.key` (the SSE-S3 test key, 64 hex digits).

use md5::{Digest, Md5};
use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig};
use s3_server::sse::SseMasterKey;
use s3_server::{sha256_hex, S3ServiceState, AWAN_FLAG_ACTIVE, NEEDLE_MAGIC, SUPERBLOCK_MAGIC};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const MASTER_KEY: [u8; 32] = [0x17; 32];

fn out_root() -> PathBuf {
    std::env::var("AWANFS_FIXTURE_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures/data-dirs"))
}

#[allow(dead_code)]
fn md5_hex(b: &[u8]) -> String {
    Md5::digest(b).iter().map(|x| format!("{:02x}", x)).collect()
}

fn body(len: usize, seed: u32) -> Vec<u8> {
    (0..len).map(|j| ((j as u32).wrapping_mul(31).wrapping_add(seed) % 251) as u8).collect()
}

/// One needle in the `FORMAT.md` layout, without an attributes block, padded to 4096.
#[allow(dead_code)]
fn needle(bucket_id: u16, key: &str, payload: &[u8], ts: u64) -> Vec<u8> {
    let mut h = [0u8; 64];
    h[0..4].copy_from_slice(&NEEDLE_MAGIC.to_le_bytes());
    h[8..12].copy_from_slice(&crc32c::crc32c(payload).to_le_bytes());
    h[12..14].copy_from_slice(&AWAN_FLAG_ACTIVE.to_le_bytes());
    h[14..16].copy_from_slice(&bucket_id.to_le_bytes());
    h[16..18].copy_from_slice(&(key.len() as u16).to_le_bytes());
    h[20..28].copy_from_slice(&xxhash_rust::xxh3::xxh3_64(key.as_bytes()).to_le_bytes());
    h[28..36].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    h[36..44].copy_from_slice(&ts.to_le_bytes());
    let md5 = Md5::digest(payload);
    h[44..52].copy_from_slice(&u64::from_be_bytes(md5[0..8].try_into().unwrap()).to_le_bytes());
    h[52..60].copy_from_slice(&u64::from_be_bytes(md5[8..16].try_into().unwrap()).to_le_bytes());
    let header_crc = crc32c::crc32c(&h[8..64]);
    h[4..8].copy_from_slice(&header_crc.to_le_bytes());
    let mut n = h.to_vec();
    n.extend_from_slice(key.as_bytes());
    n.extend_from_slice(payload);
    n.resize(n.len().div_ceil(4096) * 4096, 0);
    n
}

/// A data directory as an older AwanFS wrote it: one volume (superblock version field
/// `version_field`), no journal, one bucket in `buckets.manifest`.
#[allow(dead_code)]
fn byte_built(dir: &Path, version_field: u32) -> Value {
    std::fs::create_dir_all(dir.join("data")).unwrap();
    let mut vol = vec![0u8; 4096];
    vol[0..4].copy_from_slice(&SUPERBLOCK_MAGIC.to_le_bytes());
    vol[4..8].copy_from_slice(&1u32.to_le_bytes());
    vol[8..16].copy_from_slice(&1_700_000_000_000_000_000u64.to_le_bytes());
    let crc = crc32c::crc32c(&vol[0..16]);
    vol[16..20].copy_from_slice(&crc.to_le_bytes());
    vol[20..24].copy_from_slice(&version_field.to_le_bytes());
    let objects = [("small.txt", body(100, 1)), ("medium.bin", body(70_000, 2)), ("dir/nested.txt", body(5000, 3))];
    let mut expected = Vec::new();
    for (i, (key, payload)) in objects.iter().enumerate() {
        vol.extend_from_slice(&needle(1, key, payload, 1_700_000_000_000_000_001 + i as u64));
        expected.push(json!({
            "bucket": "old-bkt", "key": key, "size": payload.len(),
            "sha256": sha256_hex(payload), "etag": format!("\"{}\"", md5_hex(payload)),
        }));
    }
    std::fs::write(dir.join("data").join("volume_0001.dat"), vol).unwrap();
    std::fs::write(dir.join("data").join("buckets.manifest"), "+1:old-bkt\n").unwrap();
    json!({ "format": if version_field == 0 { 1 } else { version_field }, "written_by": "byte_built (FORMAT.md)", "objects": expected })
}

struct Server {
    url: String,
    handle: s3_server::reactor::ServerHandle,
    state: Arc<S3ServiceState>,
}

async fn start(data: &Path) -> Server {
    let mut st = S3ServiceState::try_with_data_dir(data).unwrap();
    st.sse_master_key = Some(Arc::new(SseMasterKey::from_raw(MASTER_KEY)));
    st.multipart.enforce_min_part_size.store(false, std::sync::atomic::Ordering::SeqCst);
    let state = Arc::new(st);
    let handle =
        start_s3_reactor_with_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&state), ReactorConfig::default()).await.unwrap();
    Server { url: format!("http://{}", handle.local_addr), handle, state }
}

async fn stop(s: Server) {
    assert!(s.handle.shutdown_gracefully(Duration::from_secs(30)).await);
    s.state.sync_all_volumes().unwrap();
    drop(s.state);
}

fn header(res: &reqwest::Response, name: &str) -> Option<String> {
    res.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string)
}

fn xml_field(xml: &str, tag: &str) -> String {
    let open = format!("<{}>", tag);
    let start = xml.find(&open).unwrap_or_else(|| panic!("no <{}> in {}", tag, xml)) + open.len();
    xml[start..start + xml[start..].find('<').unwrap()].to_string()
}

async fn format_3(dir: &Path) -> Value {
    let data = dir.join("data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(dir.join("master.key"), MASTER_KEY.iter().map(|b| format!("{:02x}", b)).collect::<String>() + "\n").unwrap();
    let c = reqwest::Client::new();
    let s = start(&data).await;
    let u = &s.url;
    let ok = |r: &reqwest::Response| assert!(r.status().is_success(), "{} {}", r.url(), r.status());

    for b in ["plain-bkt", "versioned-bkt"] {
        ok(&c.put(format!("{}/{}", u, b)).send().await.unwrap());
    }
    // Bucket settings that live in the config manifest.
    let tagging = "<Tagging><TagSet><Tag><Key>team</Key><Value>fixtures</Value></Tag></TagSet></Tagging>";
    let md5 = s3_server::bucket_config::base64_encode(&Md5::digest(tagging.as_bytes()));
    ok(&c.put(format!("{}/plain-bkt?tagging", u)).header("content-md5", md5).body(tagging).send().await.unwrap());
    let versioning = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    ok(&c.put(format!("{}/versioned-bkt?versioning", u)).body(versioning).send().await.unwrap());

    // Plain objects: small, large, zero bytes, metadata, SSE-S3.
    for (key, payload) in [("small.txt", body(100, 11)), ("large.bin", body(300_000, 12)), ("empty", Vec::new())] {
        ok(&c
            .put(format!("{}/plain-bkt/{}", u, key))
            .header("content-length", payload.len())
            .body(payload)
            .send()
            .await
            .unwrap());
    }
    ok(&c
        .put(format!("{}/plain-bkt/with-metadata.txt", u))
        .header("content-type", "text/plain")
        .header("x-amz-meta-owner", "fixtures")
        .body(body(900, 13))
        .send()
        .await
        .unwrap());
    ok(&c
        .put(format!("{}/plain-bkt/secret.txt", u))
        .header("x-amz-server-side-encryption", "AES256")
        .body(body(4000, 14))
        .send()
        .await
        .unwrap());

    // Multipart: three parts of 64 KiB, 64 KiB and 1000 bytes.
    let r = c.post(format!("{}/plain-bkt/mpu.bin?uploads", u)).send().await.unwrap();
    ok(&r);
    let upload_id = xml_field(&r.text().await.unwrap(), "UploadId");
    let mut parts = String::new();
    for (n, len) in [(1, 65_536), (2, 65_536), (3, 1000)] {
        let r = c
            .put(format!("{}/plain-bkt/mpu.bin?partNumber={}&uploadId={}", u, n, upload_id))
            .body(body(len, 20 + n))
            .send()
            .await
            .unwrap();
        ok(&r);
        parts += &format!("<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", n, header(&r, "etag").unwrap());
    }
    let done = format!("<CompleteMultipartUpload>{}</CompleteMultipartUpload>", parts);
    ok(&c.post(format!("{}/plain-bkt/mpu.bin?uploadId={}", u, upload_id)).body(done).send().await.unwrap());

    // Encrypted multipart (SSE-S3): three parts of 70_000 (> 64 KiB chunk), 4_000, and 1_000 bytes.
    let r = c
        .post(format!("{}/plain-bkt/secret-mpu.bin?uploads", u))
        .header("x-amz-server-side-encryption", "AES256")
        .send()
        .await
        .unwrap();
    ok(&r);
    let sse_upload_id = xml_field(&r.text().await.unwrap(), "UploadId");
    let mut sse_parts = String::new();
    for (n, len) in [(1, 70_000), (2, 4_000), (3, 1_000)] {
        let r = c
            .put(format!("{}/plain-bkt/secret-mpu.bin?partNumber={}&uploadId={}", u, n, sse_upload_id))
            .body(body(len, 40 + n))
            .send()
            .await
            .unwrap();
        ok(&r);
        sse_parts += &format!("<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", n, header(&r, "etag").unwrap());
    }
    let sse_done = format!("<CompleteMultipartUpload>{}</CompleteMultipartUpload>", sse_parts);
    ok(&c.post(format!("{}/plain-bkt/secret-mpu.bin?uploadId={}", u, sse_upload_id)).body(sse_done).send().await.unwrap());

    // Versions and a delete marker.
    let mut versions = Vec::new();
    for seed in [31, 32] {
        let payload = body(2000 + seed as usize, seed);
        let r = c.put(format!("{}/versioned-bkt/doc", u)).body(payload.clone()).send().await.unwrap();
        ok(&r);
        versions.push((header(&r, "x-amz-version-id").unwrap(), payload));
    }
    let r = c.delete(format!("{}/versioned-bkt/doc", u)).send().await.unwrap();
    ok(&r);
    let marker = header(&r, "x-amz-version-id").unwrap();
    ok(&c.put(format!("{}/versioned-bkt/kept", u)).body(body(700, 33)).send().await.unwrap());

    // Versioned SSE-S3 objects (two distinct versions of the same key).
    let mut sse_versions = Vec::new();
    for seed in [51, 52] {
        let payload = body(3000 + seed as usize, seed);
        let r = c
            .put(format!("{}/versioned-bkt/secret-doc", u))
            .header("x-amz-server-side-encryption", "AES256")
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        ok(&r);
        sse_versions.push((header(&r, "x-amz-version-id").unwrap(), payload));
    }
    stop(s).await;

    // Read everything back after a restart (which also trims each volume to its last needle),
    // and record it.
    let s = start(&data).await;
    let mut objects = Vec::new();
    for key in ["small.txt", "large.bin", "empty", "with-metadata.txt", "secret.txt", "mpu.bin", "secret-mpu.bin"] {
        let r = c.get(format!("{}/plain-bkt/{}", s.url, key)).send().await.unwrap();
        ok(&r);
        let mut o = json!({"bucket": "plain-bkt", "key": key, "etag": header(&r, "etag")});
        if key == "secret.txt" || key == "secret-mpu.bin" {
            o["sse"] = json!(header(&r, "x-amz-server-side-encryption"));
        }
        if key == "with-metadata.txt" {
            o["meta_owner"] = json!(header(&r, "x-amz-meta-owner"));
            o["content_type"] = json!(header(&r, "content-type"));
        }
        let b = r.bytes().await.unwrap();
        o["size"] = json!(b.len());
        o["sha256"] = json!(sha256_hex(&b));
        objects.push(o);
    }
    for (vid, payload) in &versions {
        let r = c.get(format!("{}/versioned-bkt/doc?versionId={}", s.url, vid)).send().await.unwrap();
        ok(&r);
        let etag = header(&r, "etag");
        let b = r.bytes().await.unwrap();
        assert_eq!(&b[..], &payload[..]);
        objects.push(json!({"bucket": "versioned-bkt", "key": "doc", "version_id": vid, "etag": etag, "size": b.len(), "sha256": sha256_hex(&b)}));
    }
    let r = c.get(format!("{}/versioned-bkt/doc", s.url)).send().await.unwrap();
    assert_eq!(r.status(), 404, "the delete marker hides doc");
    objects.push(json!({"bucket": "versioned-bkt", "key": "doc", "deleted": true, "marker_version_id": marker}));
    let r = c.get(format!("{}/versioned-bkt/kept", s.url)).send().await.unwrap();
    ok(&r);
    let etag = header(&r, "etag");
    let b = r.bytes().await.unwrap();
    objects.push(json!({"bucket": "versioned-bkt", "key": "kept", "etag": etag, "size": b.len(), "sha256": sha256_hex(&b)}));
    for (vid, payload) in &sse_versions {
        let r = c.get(format!("{}/versioned-bkt/secret-doc?versionId={}", s.url, vid)).send().await.unwrap();
        ok(&r);
        let etag = header(&r, "etag");
        let sse = header(&r, "x-amz-server-side-encryption");
        let b = r.bytes().await.unwrap();
        assert_eq!(&b[..], &payload[..]);
        objects.push(json!({"bucket": "versioned-bkt", "key": "secret-doc", "version_id": vid, "etag": etag, "sse": sse, "size": b.len(), "sha256": sha256_hex(&b)}));
    }
    let tags = c.get(format!("{}/plain-bkt?tagging", s.url)).send().await.unwrap().text().await.unwrap();
    assert!(tags.contains("<Value>fixtures</Value>"), "{}", tags);
    stop(s).await;
    // Strip host-specific wall-clock/boot-id checkpoint so committed fixtures stay portable (#800).
    let _ = std::fs::remove_file(data.join(s3_server::clock::CLOCK_CHECKPOINT_FILE));
    json!({
        "format": s3_server::FORMAT_VERSION,
        "written_by": format!("{} through its S3 API", s3_server::build_info::version_line()),
        "bucket_tagging": {"plain-bkt": {"team": "fixtures"}},
        "versioning": {"versioned-bkt": "Enabled"},
        "objects": objects,
    })
}

fn write_expected(dir: &Path, v: &Value) {
    std::fs::write(dir.join("expected.json"), serde_json::to_string_pretty(v).unwrap() + "\n").unwrap();
}

#[tokio::test]
#[ignore = "writes the committed fixtures; run by hand (see the top of this file)"]
async fn generate_the_data_dir_fixtures() {
    // Volumes grow in 4 KiB steps here, so the fixture files stay small.
    std::env::set_var("AWAN_VOLUME_GROWTH_STEP", "4096");
    std::env::remove_var("AWAN_SPARSE_VOLUME");
    let root = out_root();
    let cur = format!("format-{}", s3_server::FORMAT_VERSION);
    let _ = std::fs::remove_dir_all(root.join(&cur).join("data"));
    let dir = root.join(&cur);
    let v = format_3(&dir).await;
    write_expected(&dir, &v);
    println!("fixtures written under {}", dir.display());
}
