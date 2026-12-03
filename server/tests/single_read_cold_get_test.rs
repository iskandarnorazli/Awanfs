//! Regression tests for #643: hinted single-read cold GETs and wrong-hint safety.

use bytes::Bytes;
use s3_server::attrs::{Attrs, TAG_CONTENT_TYPE};
use s3_server::direct_io::SECTOR_SIZE;
use s3_server::s3_api::S3ServiceState;
use s3_server::volume::{VolumeError, VolumeManager};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_643_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| ((i * 131 + seed as usize * 7 + 13) % 251) as u8).collect()
}

fn sector_hint(key_len: usize, payload_len: usize) -> usize {
    (64 + key_len + payload_len).div_ceil(SECTOR_SIZE) * SECTOR_SIZE
}

#[test]
fn hinted_read_uses_one_disk_read_and_handles_wrong_hints() {
    let dir = temp_dir("hints");
    let vm = VolumeManager::open(&dir, 1).unwrap();
    let work = vm.work_counters();

    // 4 KiB, 64 KiB, and 1 MiB payloads: exact hint reads each in 1 disk_read without mapping.
    for (idx, len) in [(0u8, 4 * 1024), (1u8, 64 * 1024), (2u8, 1024 * 1024)] {
        let key = format!("obj-{}", idx);
        let payload = pattern(len, idx);
        let loc = vm.write_needle_at(7, &key, &payload, 0, 0, 0, None).unwrap();

        let before = work.snapshot();
        let (hdr, got) = vm
            .needle_header_and_payload_unverified_with_hint(loc.offset, Some(sector_hint(key.len(), len)))
            .unwrap();
        let d = work.snapshot().since(&before);
        assert_eq!(d.disk_reads, 1, "expected 1 read for hinted {} B needle", len);
        assert_eq!(hdr.payload_size as usize, len);
        assert_eq!(got.as_ref(), &payload[..]);

        let before = work.snapshot();
        let verified = vm
            .read_needle_bytes_verified_with_hint(7, loc.offset, Some(sector_hint(key.len(), len)))
            .unwrap();
        assert_eq!(work.snapshot().since(&before).disk_reads, 1);
        assert_eq!(verified.as_ref(), &payload[..]);
    }

    // Wrong too-small hints on a 64 KiB needle still return the full payload via fallback.
    let big_payload = pattern(64 * 1024, 9);
    let big_loc = vm.write_needle_at(7, "small-hint", &big_payload, 0, 0, 0, None).unwrap();
    for small_hint in [1usize, SECTOR_SIZE, 16 * 1024] {
        let before = work.snapshot();
        let (_, got) = vm
            .needle_header_and_payload_unverified_with_hint(big_loc.offset, Some(small_hint))
            .unwrap();
        assert_eq!(work.snapshot().since(&before).disk_reads, 2);
        assert_eq!(got.as_ref(), &big_payload[..]);
    }

    // Wrong too-large hint on the tail needle (extends past EOF) falls back to first-sector read
    // rather than falsely reporting TornNeedleAtOffset.
    let tail_payload = pattern(4 * 1024, 11);
    let tail_loc = vm.write_needle_at(7, "tail", &tail_payload, 0, 0, 0, None).unwrap();
    let (_, got) = vm
        .needle_header_and_payload_unverified_with_hint(tail_loc.offset, Some(1024 * 1024))
        .unwrap();
    assert_eq!(got.as_ref(), &tail_payload[..]);

    // A truly torn needle past EOF still returns TornNeedleAtOffset even with a hint.
    assert!(matches!(
        vm.needle_header_and_payload_unverified_with_hint(1u64 << 40, Some(64 * 1024)),
        Err(VolumeError::TornNeedleAtOffset(_))
    ));
    assert_eq!(vm.remap_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn state_load_payload_and_copy_use_single_read_and_handle_attrs_spill() {
    let dir = temp_dir("state");
    let state = S3ServiceState::with_data_dir(&dir);
    let b_id = state.engine.write().create_bucket("bkt").unwrap();

    // Plain 64 KiB object: load_payload_for_bucket_key and read_object_bytes each take 1 read.
    let p64 = Bytes::from(pattern(64 * 1024, 4));
    let (off64, flags64) = state.store_object(b_id, "bkt", "plain64", &[], &p64, 0, 0, 0, None).await.unwrap();
    state.payload_cache.clear();

    let before = state.work.snapshot();
    let got = state.load_payload_for_bucket_key(b_id, "bkt", "plain64", off64, p64.len()).unwrap();
    assert_eq!(state.work.snapshot().since(&before).disk_reads, 1);
    assert_eq!(got, p64);

    state.payload_cache.clear();
    let before = state.work.snapshot();
    let copied = state.read_object_bytes(b_id, "plain64", off64, p64.len() as u64, flags64).unwrap();
    assert_eq!(state.work.snapshot().since(&before).disk_reads, 1);
    assert_eq!(copied, p64);

    // Object with attributes that cross a sector boundary (64 + key + payload fits in 1 sector,
    // attrs pushes total past 1 sector): hint reads 1 sector, fallback reads sector 2.
    let mut attrs = Attrs::new();
    attrs.set(TAG_CONTENT_TYPE, b"application/octet-stream");
    let attrs_bytes = attrs.encode().unwrap();
    let p_edge = Bytes::from(pattern(4010, 5));
    let (off_edge, _) = state
        .store_object(b_id, "bkt", "edgekey", &attrs_bytes, &p_edge, 0, 0, 0, None)
        .await
        .unwrap();
    assert_eq!(sector_hint("edgekey".len(), p_edge.len()), SECTOR_SIZE);
    state.payload_cache.clear();

    let before = state.work.snapshot();
    let got_edge = state
        .load_payload_for_bucket_key(b_id, "bkt", "edgekey", off_edge, p_edge.len())
        .unwrap();
    assert_eq!(state.work.snapshot().since(&before).disk_reads, 2);
    assert_eq!(got_edge, p_edge);

    let _ = std::fs::remove_dir_all(&dir);
}
