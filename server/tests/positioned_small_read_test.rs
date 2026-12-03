//! #612 (owner decision, option A): reads of small needles, their headers and their attribute
//! blocks use positioned reads, so the volume being written is never mapped. On Windows a mapping
//! of that file made every FlushFileBuffers scale with the mapped pages (about 10x slower PUTs).

use s3_server::attrs::{Attrs, TAG_CONTENT_TYPE};
use s3_server::volume::VolumeManager;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_612_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn cold_small_reads_on_the_active_volume_never_map_it() {
    let dir = temp_dir("cold_reads");
    let vm = VolumeManager::open(&dir, 1).unwrap();
    assert_eq!(vm.remap_count(), 0);

    let mut attrs = Attrs::new();
    attrs.set(TAG_CONTENT_TYPE, b"text/plain");
    let attrs = attrs.encode().unwrap();
    let mut written = Vec::new();
    for i in 0..24u32 {
        let payload: Vec<u8> = (0..(64 * 1024 + i as usize * 4093)).map(|j| (j as u32 ^ i) as u8).collect();
        let loc = vm
            .write_needle_with_attrs(7, &format!("k{}", i), &attrs, &payload, 0, 0, 0, None)
            .unwrap();
        written.push((loc, payload));
        // The volume keeps growing while it is read: each read is cold for its needle.
        let (first, first_payload) = &written[0];
        assert_eq!(vm.read_needle_bytes_verified(7, first.offset).unwrap().as_ref(), &first_payload[..]);
    }
    for (loc, payload) in &written {
        let header = vm.read_header(loc.offset).unwrap();
        assert_eq!(header.payload_size, payload.len() as u64);
        assert_eq!(vm.read_attrs(loc.offset).unwrap().content_type(), Some("text/plain"));
        assert_eq!(vm.read_needle_bytes_verified(7, loc.offset).unwrap().as_ref(), &payload[..]);
        assert_eq!(vm.needle_payload_unverified(loc.offset).unwrap().as_ref(), &payload[..]);
        assert_eq!(vm.read_needle_bytes(1, loc.offset, loc.payload_crc32c).unwrap().as_ref(), &payload[..]);
    }
    assert_eq!(vm.remap_count(), 0, "a small read mapped the active volume");

    // A needle past the end of the file (far beyond its preallocated end, #178) is torn, as it
    // was through the mapping.
    assert!(matches!(
        vm.read_header(1u64 << 40),
        Err(s3_server::volume::VolumeError::TornNeedleAtOffset(_))
    ));
    let _ = std::fs::remove_dir_all(&dir);
}
