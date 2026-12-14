//! #843: Completed multipart uploads must reclaim `.staging/<upload_id>` directories and
//! keep `MultipartManager` caches (`staged_mmaps`, `completed_results`, `upload_states`,
//! `completed_extents`) strictly bounded on overwrite, delete, version deletion, and compaction.

use s3_server::clock::ManualClock;
use s3_server::volume::Durability;
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SEC: u64 = 1_000_000_000;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_mp_reclaim_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn staging_stats(staging_dir: &Path) -> (usize, u64) {
    let mut dirs = 0usize;
    let mut bytes = 0u64;
    if let Ok(rd) = std::fs::read_dir(staging_dir) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                dirs += 1;
                if let Ok(inner) = std::fs::read_dir(&p) {
                    for f in inner.flatten() {
                        if let Ok(meta) = f.metadata() {
                            bytes += meta.len();
                        }
                    }
                }
            }
        }
    }
    (dirs, bytes)
}

fn extract_tag(xml: &str, tag: &str) -> String {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let s = xml.find(&open).expect("missing open tag") + open.len();
    let e = xml[s..].find(&close).expect("missing close tag") + s;
    xml[s..e].to_string()
}

/// Runs CreateMultipartUpload -> 2 UploadParts -> CompleteMultipartUpload and returns
/// `(upload_id, version_id_opt)`.
async fn put_multipart(
    client: &reqwest::Client,
    url: &str,
    bucket: &str,
    key: &str,
    p1: Vec<u8>,
    p2: Vec<u8>,
) -> (String, Option<String>) {
    let init = client
        .post(format!("{}/{}/{}?uploads", url, bucket, key))
        .send()
        .await
        .unwrap();
    assert_eq!(init.status(), 200);
    let upload_id = extract_tag(&init.text().await.unwrap(), "UploadId");

    let r1 = client
        .put(format!("{}/{}/{}?partNumber=1&uploadId={}", url, bucket, key, upload_id))
        .body(p1)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let e1 = r1.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let r2 = client
        .put(format!("{}/{}/{}?partNumber=2&uploadId={}", url, bucket, key, upload_id))
        .body(p2)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let e2 = r2.headers().get("etag").unwrap().to_str().unwrap().to_string();

    let body = format!(
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part>\
         </CompleteMultipartUpload>",
        e1, e2
    );
    let comp = client
        .post(format!("{}/{}/{}?uploadId={}", url, bucket, key, upload_id))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(comp.status(), 200);
    let vid = comp
        .headers()
        .get("x-amz-version-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let _ = comp.text().await.unwrap();
    (upload_id, vid)
}

#[tokio::test]
async fn overwrite_and_delete_reclaim_multipart_staging_and_mmaps() {
    let dir = temp_dir("overwrite_delete");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    state.multipart.enforce_min_part_size.store(false, Ordering::Relaxed);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(client.put(format!("{}/mpbkt", url)).send().await.unwrap().status(), 200);

    // 1. Complete multipart upload #1 and GET it (populating staged_mmaps).
    let (u1, _) = put_multipart(&client, &url, "mpbkt", "obj/a.bin", vec![b'A'; 32 * 1024], vec![b'B'; 16 * 1024]).await;
    let u1_dir = state.multipart.staging_dir.join(&u1);
    assert!(u1_dir.exists(), "live upload #1 staging dir must exist");
    let g1 = client.get(format!("{}/mpbkt/obj/a.bin", url)).send().await.unwrap();
    assert_eq!(g1.status(), 200);
    assert_eq!(g1.bytes().await.unwrap().len(), 48 * 1024);

    // 2. Overwrite with multipart upload #2 -> #1 staging dir must be reclaimed.
    let (u2, _) = put_multipart(&client, &url, "mpbkt", "obj/a.bin", vec![b'C'; 24 * 1024], vec![b'D'; 24 * 1024]).await;
    let u2_dir = state.multipart.staging_dir.join(&u2);
    assert!(!u1_dir.exists(), "superseded upload #1 staging dir must be removed on durable overwrite");
    assert!(u2_dir.exists(), "live upload #2 staging dir must exist");
    let g2 = client.get(format!("{}/mpbkt/obj/a.bin", url)).send().await.unwrap();
    assert_eq!(g2.status(), 200);
    let g2_bytes = g2.bytes().await.unwrap();
    assert_eq!(&g2_bytes[..4], b"CCCC");

    // 3. Overwrite with a plain single PUT -> #2 staging dir and completed_extents must be reclaimed.
    let p_single = client
        .put(format!("{}/mpbkt/obj/a.bin", url))
        .body("plain-body")
        .send()
        .await
        .unwrap();
    assert_eq!(p_single.status(), 200);
    assert!(!u2_dir.exists(), "upload #2 staging dir must be removed on single-PUT overwrite");
    assert_eq!(
        client.get(format!("{}/mpbkt/obj/a.bin", url)).send().await.unwrap().text().await.unwrap(),
        "plain-body"
    );

    // 4. Complete multipart upload #3, read it, then DELETE it -> #3 staging dir and staged_mmaps reclaimed.
    let (u3, _) = put_multipart(&client, &url, "mpbkt", "obj/b.bin", vec![b'E'; 16 * 1024], vec![b'F'; 16 * 1024]).await;
    let u3_dir = state.multipart.staging_dir.join(&u3);
    assert!(u3_dir.exists());
    let g3 = client.get(format!("{}/mpbkt/obj/b.bin", url)).send().await.unwrap();
    assert_eq!(g3.status(), 200);
    let _ = g3.bytes().await.unwrap();

    assert_eq!(client.delete(format!("{}/mpbkt/obj/b.bin", url)).send().await.unwrap().status(), 204);
    assert!(!u3_dir.exists(), "deleted multipart upload #3 staging dir must be removed");
    assert_eq!(state.multipart.staged_mmaps.read().len(), 0, "dead staged_mmaps entries must be evicted");
    assert_eq!(staging_stats(&state.multipart.staging_dir).0, 0, "no orphaned staging dirs may remain");

    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn fast_durability_reclaims_multipart_staging_on_compaction_and_reclaim_within() {
    let dir = temp_dir("fast_compaction");
    let clock = Arc::new(ManualClock::new(1_000 * SEC));
    let state = Arc::new(S3ServiceState::with_data_dir_and_clock(&dir, clock.clone()));
    state.set_durability(Durability::Fast);
    state.set_reclaim_within(Duration::from_secs(60));
    state.multipart.enforce_min_part_size.store(false, Ordering::Relaxed);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(client.put(format!("{}/fastbkt", url)).send().await.unwrap().status(), 200);

    let marker = b"#843-multipart-secret-bytes-";
    let part = marker.repeat(1024);
    let (u1, _) = put_multipart(&client, &url, "fastbkt", "secret.bin", part.clone(), part).await;
    let u1_dir = state.multipart.staging_dir.join(&u1);
    assert!(u1_dir.exists());

    assert_eq!(client.delete(format!("{}/fastbkt/secret.bin", url)).send().await.unwrap().status(), 204);
    // In fast durability, deletion is not synced immediately so staging waits for compaction.
    assert!(u1_dir.exists(), "fast durability defers staging removal until compaction");

    clock.advance(61 * SEC);
    let rep = state.reclaim_once().await.unwrap();
    assert!(rep.is_some(), "reclaim_once must compact the volume holding the dead multipart manifest");
    assert!(!u1_dir.exists(), "compaction must reclaim dead multipart staging dir in fast mode");
    assert_eq!(staging_stats(&state.multipart.staging_dir).0, 0);

    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn versioned_multipart_preserves_older_version_until_permanently_deleted() {
    let dir = temp_dir("versioned");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    state.multipart.enforce_min_part_size.store(false, Ordering::Relaxed);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(client.put(format!("{}/verbkt", url)).send().await.unwrap().status(), 200);
    let enable_ver = client
        .put(format!("{}/verbkt?versioning", url))
        .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
        .send()
        .await
        .unwrap();
    assert_eq!(enable_ver.status(), 200);

    let (u1, v1) = put_multipart(&client, &url, "verbkt", "doc.bin", vec![b'1'; 16 * 1024], vec![b'1'; 16 * 1024]).await;
    let v1 = v1.expect("v1 version id");
    let (u2, v2) = put_multipart(&client, &url, "verbkt", "doc.bin", vec![b'2'; 16 * 1024], vec![b'2'; 16 * 1024]).await;
    let v2 = v2.expect("v2 version id");

    let u1_dir = state.multipart.staging_dir.join(&u1);
    let u2_dir = state.multipart.staging_dir.join(&u2);
    assert!(u1_dir.exists(), "v1 staging dir must stay alive while v1 exists");
    assert!(u2_dir.exists(), "v2 staging dir must stay alive while v2 exists");

    let r1 = client.get(format!("{}/verbkt/doc.bin?versionId={}", url, v1)).send().await.unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(&r1.bytes().await.unwrap()[..4], b"1111");

    // Permanently delete v1 -> u1 staging dir is reclaimed; v2 stays readable.
    let d1 = client.delete(format!("{}/verbkt/doc.bin?versionId={}", url, v1)).send().await.unwrap();
    assert_eq!(d1.status(), 204);
    assert!(!u1_dir.exists(), "permanently deleted v1 staging dir must be reclaimed");
    assert!(u2_dir.exists(), "live v2 staging dir must remain untouched");

    let r2 = client.get(format!("{}/verbkt/doc.bin?versionId={}", url, v2)).send().await.unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(&r2.bytes().await.unwrap()[..4], b"2222");

    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn repeated_multipart_overwrites_keep_staging_and_caches_strictly_bounded() {
    let dir = temp_dir("bounded_100");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    state.multipart.enforce_min_part_size.store(false, Ordering::Relaxed);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(client.put(format!("{}/soakbkt", url)).send().await.unwrap().status(), 200);

    for i in 0..100u32 {
        let key = format!("mp/k-{}.bin", i % 2);
        let fill = b'a' + (i % 26) as u8;
        let _ = put_multipart(&client, &url, "soakbkt", &key, vec![fill; 16 * 1024], vec![fill; 16 * 1024]).await;
        let g = client.get(format!("{}/soakbkt/{}", url, key)).send().await.unwrap();
        assert_eq!(g.status(), 200);
        let bytes = g.bytes().await.unwrap();
        assert_eq!(bytes.len(), 32 * 1024);
        assert_eq!(bytes[0], fill);
    }

    let (dirs, bytes) = staging_stats(&state.multipart.staging_dir);
    let mmaps = state.multipart.staged_mmaps.read().len();
    let completed = state.multipart.completed_results.read().len();
    let states = state.multipart.upload_states.read().len();
    let extents = state.multipart.completed_extents.read().len();

    eprintln!(
        "[#843 measurement] 100 multipart overwrites (2 live keys): staging_dirs={} staging_bytes={} staged_mmaps={} completed_results={} upload_states={} completed_extents={}",
        dirs, bytes, mmaps, completed, states, extents
    );

    assert!(dirs <= 2, "expected <= 2 live staging dirs, got {}", dirs);
    assert!(bytes <= 128 * 1024, "expected <= 128 KiB staged bytes, got {}", bytes);
    assert!(mmaps <= 4, "expected <= 4 staged_mmaps entries, got {}", mmaps);
    assert_eq!(extents, 2, "expected 2 live completed_extents entries, got {}", extents);

    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn multipart_manager_bounds_finished_upload_history_and_staged_mmaps() {
    let dir = temp_dir("manager_caps");
    let mp = s3_server::multipart::MultipartManager::with_staging_dir(dir.join(".staging"));
    let p_bytes = vec![b'x'; 1024];

    // 4,300 aborted uploads must keep upload_states bounded (<= 4,096) while active uploads stay tracked.
    let active_id = mp.create_upload("bkt", 1, "active-key").unwrap();
    for i in 0..4300u32 {
        let uid = mp.create_upload("bkt", 1, &format!("k-{}", i)).unwrap();
        mp.abort_upload(&uid).unwrap();
    }
    let state_len = mp.upload_states.read().len();
    assert!(
        state_len <= 4097,
        "upload_states must be bounded (<= 4096 finished + 1 active), got {}",
        state_len
    );
    assert!(mp.uploads.read().contains_key(&active_id), "active upload must never be evicted");
    assert!(mp.upload_states.read().contains_key(&active_id), "active upload state must never be evicted");
    mp.abort_upload(&active_id).unwrap();

    // 600 distinct staged part files mapped via get_or_mmap_part must stay capped (<= 512).
    let files_dir = dir.join("mmaps");
    std::fs::create_dir_all(&files_dir).unwrap();
    for i in 0..600u32 {
        let p = files_dir.join(format!("p-{:04}.dat", i));
        std::fs::write(&p, &p_bytes).unwrap();
        let _ = mp.get_or_mmap_part(&p).unwrap();
    }
    let mmap_len = mp.staged_mmaps.read().len();
    assert!(
        mmap_len <= 512,
        "staged_mmaps must be capped at <= 512, got {}",
        mmap_len
    );

    let _ = std::fs::remove_dir_all(&dir);
}
