//! #848: Metadata corruption propagation, 16-bit bucket_id cap, and tombstoned slot reclamation.

use reqwest::StatusCode;
use s3_server::{
    start_s3_reactor, S3ServiceState, SpillIndex, StorageEngine, ERR_CAPACITY, ERR_SPILL,
    FLAG_ACTIVE,
};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

fn temp_dir(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let d = std::env::temp_dir().join(format!(
        "awanfs_meta_hardening_{}_{}_{}",
        name,
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Corrupts the first data payload byte of every `.seg` file under `dir/meta` so block CRC32C fails.
fn corrupt_all_meta_segments(dir: &Path) -> usize {
    let meta_dir = dir.join("meta");
    let mut corrupted = 0usize;
    for entry in std::fs::read_dir(&meta_dir).expect("read meta/") {
        let p = entry.unwrap().path();
        if p.extension().and_then(|e| e.to_str()) == Some("seg") {
            let mut bytes = std::fs::read(&p).unwrap();
            assert!(bytes.len() >= 8192, "segment {} unexpectedly tiny ({})", p.display(), bytes.len());
            // Flip bits inside data block 0 (starts at offset 4096; bytes 0..4096 are the header).
            bytes[4096 + 8] ^= 0xFF;
            bytes[4096 + 16] ^= 0xAA;
            std::fs::write(&p, &bytes).unwrap();
            corrupted += 1;
        }
    }
    assert!(corrupted > 0, "expected at least one .seg file under {}", meta_dir.display());
    corrupted
}

/// P0-10 (unit): Corrupt spill segment must return `Err(ERR_SPILL)` from `get_object` and
/// `update_object_offset`, never silently turn corruption into `ERR_NOT_FOUND` or `Ok(())`.
#[test]
fn corrupt_spill_segment_returns_err_spill_never_not_found() {
    let dir = temp_dir("corrupt_unit");
    let spill = SpillIndex::open(&dir).unwrap();
    let mut engine = StorageEngine::new(2, 4096, 4096);
    engine.attach_spill_index(spill.clone());
    let b_id = engine.create_bucket("corrupt-unit-bkt").unwrap();

    // First 2 keys fill in-memory table; keys 3..4 go to spill.
    engine.put_object(b_id, b"k1", 4096, 10, 1, 1, 0, FLAG_ACTIVE).unwrap();
    engine.put_object(b_id, b"k2", 8192, 10, 2, 2, 0, FLAG_ACTIVE).unwrap();
    engine.put_object(b_id, b"k3", 12288, 10, 3, 3, 0, FLAG_ACTIVE).unwrap();
    engine.put_object(b_id, b"k4", 16384, 10, 4, 4, 0, FLAG_ACTIVE).unwrap();
    spill.flush().unwrap();

    corrupt_all_meta_segments(&dir);
    assert!(
        matches!(spill.get(b_id, b"k3"), Err(s3_server::segment::SegmentError::Corrupt(_))),
        "mechanism check: raw spill.get must observe block CRC corruption"
    );

    assert_eq!(
        engine.get_object(b_id, b"k3").err(),
        Some(ERR_SPILL),
        "corrupt spill segment must return ERR_SPILL, not ERR_NOT_FOUND"
    );
    assert_eq!(
        engine.update_object_offset(b_id, b"k3", 20480).err(),
        Some(ERR_SPILL),
        "update_object_offset on corrupt spill segment must return ERR_SPILL"
    );
    assert_eq!(
        engine.try_list_keys(b_id, b"", b"", 10).err(),
        Some(ERR_SPILL),
        "try_list_keys on corrupt spill segment must return ERR_SPILL"
    );
    let mut out = [s3_server::ObjectMeta {
        key_hash: 0,
        bucket_flags: 0,
        vol_offset: 0,
        size: 0,
        etag_hi: 0,
        etag_lo: 0,
        created_at: 0,
        key_slice: 0,
    }; 10];
    assert_eq!(
        engine.try_scan_objects(b_id, b"", b"", 10, &mut out).err(),
        Some(ERR_SPILL),
        "try_scan_objects on corrupt spill segment must return ERR_SPILL"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-10 (HTTP end-to-end): GET, HEAD, and ListObjectsV2 against a corrupt spill `.seg`
/// must return 500 InternalError, never 404 NoSuchKey or a silently truncated 200 listing.
#[tokio::test]
async fn http_get_head_and_list_return_500_on_corrupt_spill_segment() {
    let dir = temp_dir("corrupt_http");
    let st = S3ServiceState::with_data_dir(&dir);
    let spill = SpillIndex::open(&dir).unwrap();
    {
        let mut eng = StorageEngine::new(2, 4096, 4096);
        eng.attach_spill_index(spill.clone());
        *st.engine.write() = eng;
    }
    let state = Arc::new(st);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    let bucket = "corrupt-http-bkt";
    assert_eq!(client.put(format!("{}/{}", base_url, bucket)).send().await.unwrap().status(), StatusCode::OK);
    for i in 1..=4 {
        let res = client
            .put(format!("{}/{}/k{}", base_url, bucket, i))
            .body(format!("val-{}", i))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    spill.flush().unwrap();

    corrupt_all_meta_segments(&dir);
    let b_id = state.engine.read().lookup_bucket(bucket).unwrap();
    assert!(
        matches!(spill.get(b_id, b"k3"), Err(s3_server::segment::SegmentError::Corrupt(_))),
        "mechanism check: raw spill.get must observe block CRC corruption"
    );

    // GET on spilled key k3 -> 500 InternalError (not 404 NoSuchKey).
    let get_res = client.get(format!("{}/{}/k3", base_url, bucket)).send().await.unwrap();
    assert_eq!(get_res.status(), StatusCode::INTERNAL_SERVER_ERROR, "GET on corrupt spill must return 500");
    let get_body = get_res.text().await.unwrap();
    assert!(get_body.contains("InternalError"), "expected InternalError XML on GET, got: {}", get_body);

    // HEAD on spilled key k3 -> 500 (not 404).
    let head_res = client.head(format!("{}/{}/k3", base_url, bucket)).send().await.unwrap();
    assert_eq!(head_res.status(), StatusCode::INTERNAL_SERVER_ERROR, "HEAD on corrupt spill must return 500");

    // ListObjectsV2 -> 500 InternalError (not silently omitting spilled keys with 200 OK).
    let list_res = client
        .get(format!("{}/{}?list-type=2", base_url, bucket))
        .send()
        .await
        .unwrap();
    assert_eq!(
        list_res.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "ListObjectsV2 on corrupt spill must return 500"
    );
    let list_body = list_res.text().await.unwrap();
    assert!(
        list_body.contains("InternalError"),
        "expected InternalError XML on ListObjectsV2, got: {}",
        list_body
    );

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// P0-11: `bucket_id` must never exceed `u16::MAX` (65,535) because `NeedleHeader.bucket_id` is `u16`.
#[tokio::test]
async fn bucket_id_capped_at_u16_max_and_http_returns_too_many_buckets() {
    let mut engine = StorageEngine::new(16, 4096, 4096);
    engine.restore_bucket(u16::MAX as u32, "max-existing-bucket");
    assert_eq!(
        engine.create_bucket("overflow-bucket"),
        Err(ERR_CAPACITY),
        "creating a bucket past u16::MAX must return ERR_CAPACITY instead of wrapping to 0u16"
    );

    let dir = temp_dir("bucket_cap_http");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    state.engine.write().restore_bucket(u16::MAX as u32, "max-existing-bucket");
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    let res = client.put(format!("{}/overflow-http-bkt", base_url)).send().await.unwrap();
    assert_eq!(
        res.status(),
        StatusCode::BAD_REQUEST,
        "CreateBucket past u16::MAX must return 400 TooManyBuckets"
    );
    let body = res.text().await.unwrap();
    assert!(body.contains("TooManyBuckets"), "expected TooManyBuckets XML, got: {}", body);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
