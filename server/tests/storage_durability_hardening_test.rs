//! #846: Storage durability, crash-recovery, superblock integrity, overflow safety,
//! and volume rollover clock/ID-bound hardening tests.

use s3_server::clock::Clock;
use s3_server::direct_io::AlignedBuffer;
use s3_server::sim::{CrashMode, SimFile, SimFs, SimRng};
use s3_server::vfile::{FileKind, VolFile, VolFs};
use s3_server::volume::{
    inspect_data_dir_read_only, Durability, NeedleHeader, ScrubNeedleResult, VolumeError,
    VolumeManager, FORMAT_VERSION, NEEDLE_MAGIC, SECTOR_SIZE, SUPERBLOCK_MAGIC, VOLUME_SHIFT,
};
use s3_server::S3ServiceState;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

fn temp_dir(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let d = std::env::temp_dir().join(format!(
        "awanfs_hardening_{}_{}_{}",
        name,
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

struct FixedClock(u64);
impl Clock for FixedClock {
    fn now_ns(&self) -> u64 {
        self.0
    }
}

struct PoisonRaceFile {
    inner: Arc<SimFile>,
    kind: FileKind,
    armed: Arc<AtomicBool>,
    raced_calls: Arc<AtomicUsize>,
    entered_first: Arc<Barrier>,
    release_first: Arc<Barrier>,
}

impl VolFile for PoisonRaceFile {
    fn write_aligned_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.inner.write_aligned_at(offset, buf)
    }
    fn read_aligned_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read_aligned_at(offset, buf)
    }
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.inner.write_at(offset, buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.inner.read_at(offset, buf)
    }
    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> io::Result<()> {
        if self.kind == FileKind::Data && self.armed.load(Ordering::SeqCst) {
            let n = self.raced_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Group sync enters first, pauses while Strict sync runs and fails.
                self.entered_first.wait();
                self.release_first.wait();
            } else if n == 1 {
                // Concurrent Strict sync fails and poisons the volume.
                return Err(io::Error::other("injected concurrent strict fsync failure"));
            }
        }
        self.inner.sync_data()
    }
    fn make_sparse(&self) -> io::Result<()> {
        self.inner.make_sparse()
    }
    fn map(&self) -> io::Result<Option<memmap2::Mmap>> {
        self.inner.map()
    }
}

struct PoisonRaceFs {
    inner: SimFs,
    armed: Arc<AtomicBool>,
    raced_calls: Arc<AtomicUsize>,
    entered_first: Arc<Barrier>,
    release_first: Arc<Barrier>,
}

impl PoisonRaceFs {
    fn new() -> Self {
        Self {
            inner: SimFs::new(),
            armed: Arc::new(AtomicBool::new(false)),
            raced_calls: Arc::new(AtomicUsize::new(0)),
            entered_first: Arc::new(Barrier::new(2)),
            release_first: Arc::new(Barrier::new(2)),
        }
    }
}

impl VolFs for PoisonRaceFs {
    type File = PoisonRaceFile;
    fn open(&self, path: &Path, kind: FileKind, create: bool) -> io::Result<Arc<Self::File>> {
        let inner = self.inner.open(path, kind, create)?;
        Ok(Arc::new(PoisonRaceFile {
            inner,
            kind,
            armed: Arc::clone(&self.armed),
            raced_calls: Arc::clone(&self.raced_calls),
            entered_first: Arc::clone(&self.entered_first),
            release_first: Arc::clone(&self.release_first),
        }))
    }
    fn exists(&self, path: &Path) -> bool {
        self.inner.exists(path)
    }
    fn remove(&self, path: &Path) -> io::Result<()> {
        self.inner.remove(path)
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<PathBuf>> {
        self.inner.list(dir)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.inner.sync_dir(dir)
    }
}

/// P0-05 (sync path): A concurrent Strict fsync failure that poisons the volume while a
/// Group sync is inside `sync_files_once` must NOT allow the Group writer to return `Ok(())`.
#[test]
fn group_commit_poison_toctou_does_not_ack_lost_write_sync() {
    let fs = PoisonRaceFs::new();
    let vm = Arc::new(
        VolumeManager::open_with(
            &fs,
            Path::new("/data"),
            1,
            false,
            Arc::new(FixedClock(1_700_000_000_000_000_000)),
        )
        .unwrap(),
    );
    vm.set_durability(Durability::Group);

    let seq1 = vm.write_needle(1, "k1", b"v1", 1, 0, 0).unwrap().seq;
    let seq2 = vm.write_needle(1, "k2", b"v2", 1, 0, 0).unwrap().seq;

    fs.armed.store(true, Ordering::SeqCst);

    let vm_group = Arc::clone(&vm);
    let group_handle = std::thread::spawn(move || vm_group.make_durable_with_mode(seq1, Durability::Group));

    // Wait until the Group syncer is inside `file.sync_data()`.
    fs.entered_first.wait();

    // Concurrent Strict write fails fsync and poisons the volume while Group is in flight.
    let strict_res = vm.make_durable_with_mode(seq2, Durability::Strict);
    match strict_res {
        Err(VolumeError::Io(e)) => {
            assert!(
                e.to_string().contains("injected concurrent strict fsync failure"),
                "unexpected strict error: {}",
                e
            );
        }
        other => panic!("expected strict Io error, got {:?}", other),
    }

    // Release Group syncer; volume is now poisoned and `synced` is still 0.
    fs.release_first.wait();

    let group_res = group_handle.join().unwrap();
    match group_res {
        Err(VolumeError::Io(e)) => {
            assert!(
                e.to_string().contains("earlier sync") || e.to_string().contains("poison"),
                "expected poisoned error on Group writer, got: {}",
                e
            );
        }
        other => panic!(
            "Group writer returned {:?} even though volume was poisoned while sync was in flight!",
            other
        ),
    }
}

/// P0-05 (async path): Same concurrent poison TOCTOU race through `make_durable_async_with_mode`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_commit_poison_toctou_does_not_ack_lost_write_async() {
    let fs = PoisonRaceFs::new();
    let vm = Arc::new(
        VolumeManager::open_with(
            &fs,
            Path::new("/data"),
            1,
            false,
            Arc::new(FixedClock(1_700_000_000_000_000_000)),
        )
        .unwrap(),
    );
    vm.set_durability(Durability::Group);

    let seq1 = vm.write_needle(1, "k1", b"v1", 1, 0, 0).unwrap().seq;
    let seq2 = vm.write_needle(1, "k2", b"v2", 1, 0, 0).unwrap().seq;

    fs.armed.store(true, Ordering::SeqCst);

    let vm_group = Arc::clone(&vm);
    let group_task = tokio::spawn(async move {
        vm_group.make_durable_async_with_mode(seq1, Durability::Group).await
    });

    // Block on a separate thread so we don't starve the tokio worker pool.
    let entered = Arc::clone(&fs.entered_first);
    tokio::task::spawn_blocking(move || entered.wait()).await.unwrap();

    let strict_res = vm.make_durable_async_with_mode(seq2, Durability::Strict).await;
    match strict_res {
        Err(VolumeError::Io(e)) => {
            assert!(
                e.to_string().contains("injected concurrent strict fsync failure"),
                "unexpected strict error: {}",
                e
            );
        }
        other => panic!("expected strict Io error, got {:?}", other),
    }

    let release = Arc::clone(&fs.release_first);
    tokio::task::spawn_blocking(move || release.wait()).await.unwrap();

    let group_res = group_task.await.unwrap();
    match group_res {
        Err(VolumeError::Io(e)) => {
            assert!(
                e.to_string().contains("earlier sync") || e.to_string().contains("poison"),
                "expected poisoned error on async Group writer, got: {}",
                e
            );
        }
        other => panic!(
            "async Group writer returned {:?} even though volume was poisoned while sync was in flight!",
            other
        ),
    }
}

/// P0-12: An empty volume that loses its unsynced superblock bytes before any write is
/// acknowledged (either truncated to 0 or left as an all-zero 4096-byte inode) must recover
/// cleanly on reopen, while a non-empty volume with a zeroed superblock must fail closed.
#[test]
fn new_volume_superblock_survives_immediate_power_loss_crash() {
    let fs = SimFs::new_with_dir_fsync();
    let dir = Path::new("/data");
    let ts = 1_750_000_000_000_000_000u64;
    let _vm = VolumeManager::open_with(&fs, dir, 1, false, Arc::new(FixedClock(ts))).unwrap();

    // Crash immediately after open_with before any write is acknowledged.
    let mut rng = SimRng::new(1);
    let fs_after = fs.crashed(CrashMode::DropUnsynced, &mut rng);

    let dat_path = dir.join("volume_0001.dat");
    assert!(fs_after.exists(&dat_path), "volume file entry must survive crash via sync_dir");

    // Reopening after crash recovers cleanly and writes a valid superblock; after first sync it persists.
    let vm2 = VolumeManager::open_with(&fs_after, dir, 1, false, Arc::new(FixedClock(ts))).unwrap();
    vm2.sync_now().unwrap();
    let fs_after_sync = fs_after.crashed(CrashMode::DropUnsynced, &mut rng);
    let f = fs_after_sync.open(&dat_path, FileKind::Data, false).unwrap();
    assert_eq!(f.len().unwrap(), SECTOR_SIZE as u64);
    let mut sb = AlignedBuffer::new(SECTOR_SIZE);
    f.read_aligned_at(0, &mut sb).unwrap();
    assert_eq!(u32::from_le_bytes(sb[0..4].try_into().unwrap()), SUPERBLOCK_MAGIC);
    assert_eq!(u32::from_le_bytes(sb[4..8].try_into().unwrap()), 1);
    assert_eq!(u64::from_le_bytes(sb[8..16].try_into().unwrap()), ts);
    assert_eq!(
        u32::from_le_bytes(sb[16..20].try_into().unwrap()),
        crc32c::crc32c(&sb[0..16])
    );

    // Simulate ext4/XFS leaving an empty 4096-byte zero-filled inode on power loss before first write.
    let fs_zero = SimFs::new_with_dir_fsync();
    let zf = fs_zero.open(&dat_path, FileKind::Data, true).unwrap();
    zf.write_aligned_at(0, &AlignedBuffer::new(SECTOR_SIZE)).unwrap();
    zf.sync_data().unwrap();
    fs_zero.sync_dir(dir).unwrap();
    drop(zf);
    let recovered = VolumeManager::open_with(&fs_zero, dir, 1, false, Arc::new(FixedClock(ts)));
    assert!(
        recovered.is_ok(),
        "empty 4096-byte zero-filled volume must recover cleanly, got {:?}",
        recovered.err()
    );

    // Non-empty volume (> 4096 B) with zeroed superblock must still fail closed with InvalidSuperblock.
    let fs_corrupt = SimFs::new_with_dir_fsync();
    let cf = fs_corrupt.open(&dat_path, FileKind::Data, true).unwrap();
    cf.write_aligned_at(0, &AlignedBuffer::new(SECTOR_SIZE * 2)).unwrap();
    cf.sync_data().unwrap();
    fs_corrupt.sync_dir(dir).unwrap();
    drop(cf);
    match VolumeManager::open_with(&fs_corrupt, dir, 1, false, Arc::new(FixedClock(ts))) {
        Err(VolumeError::InvalidSuperblock) => {}
        other => panic!(
            "non-empty volume with zeroed superblock must return InvalidSuperblock, got {:?}",
            other.map(|_| ())
        ),
    }
}

/// P1-08: Truncated (< 4096 B) volume rewrite must write timestamp + valid CRC32C so reopening
/// after syncing succeeds with valid superblock CRC.
#[test]
fn truncated_volume_superblock_rewrite_writes_crc_and_syncs() {
    let fs = SimFs::new_with_dir_fsync();
    let dir = Path::new("/data");
    let dat_path = dir.join("volume_0001.dat");
    let f = fs.open(&dat_path, FileKind::Data, true).unwrap();
    f.set_len(128).unwrap();
    f.sync_data().unwrap();
    fs.sync_dir(dir).unwrap();
    drop(f);

    let ts = 1_760_000_000_000_000_000u64;
    let vm = VolumeManager::open_with(&fs, dir, 1, false, Arc::new(FixedClock(ts))).unwrap();
    vm.sync_now().unwrap();
    let mut rng = SimRng::new(2);
    let fs = fs.crashed(CrashMode::DropUnsynced, &mut rng);

    // Reopen after crash: rewritten superblock must have valid CRC and survive crash.
    let reopened = VolumeManager::open_with(&fs, dir, 1, false, Arc::new(FixedClock(ts)));
    assert!(reopened.is_ok(), "reopening rewritten superblock failed: {:?}", reopened.err());

    let f = fs.open(&dat_path, FileKind::Data, false).unwrap();
    let mut sb = AlignedBuffer::new(SECTOR_SIZE);
    f.read_aligned_at(0, &mut sb).unwrap();
    assert_eq!(u64::from_le_bytes(sb[8..16].try_into().unwrap()), ts);
    let expected_crc = crc32c::crc32c(&sb[0..16]);
    assert_eq!(u32::from_le_bytes(sb[16..20].try_into().unwrap()), expected_crc);
}

/// P1-08: Superblock CRC32C mismatch and volume_id mismatch must be rejected by both
/// `VolumeManager::open_with` and `inspect_volume_read_only`, while a newer FORMAT_VERSION
/// still reports `UnsupportedFormat`.
#[test]
fn superblock_crc_and_volume_id_verified_on_open_and_inspect() {
    let dir = temp_dir("sb_verify");
    {
        let _vm = VolumeManager::open_mode(&dir, 1, false).unwrap();
    }
    let dat_path = dir.join("volume_0001.dat");
    let good = std::fs::read(&dat_path).unwrap();

    // 1. Corrupt CRC byte -> InvalidSuperblock on open & error on inspect.
    let mut bad_crc = good.clone();
    bad_crc[16] ^= 0xFF;
    std::fs::write(&dat_path, &bad_crc).unwrap();
    match VolumeManager::open_mode(&dir, 1, false) {
        Err(VolumeError::InvalidSuperblock) => {}
        other => panic!("expected InvalidSuperblock on bad CRC, got {:?}", other.map(|_| ())),
    }
    let inspect_err = inspect_data_dir_read_only(&dir).unwrap_err();
    assert!(
        inspect_err.contains("CRC") || inspect_err.contains("crc") || inspect_err.contains("superblock"),
        "expected superblock CRC error from inspect, got: {}",
        inspect_err
    );

    // 2. Wrong volume_id (with valid CRC for volume_id = 2) in volume_0001.dat -> InvalidSuperblock.
    let mut wrong_vid = good.clone();
    wrong_vid[4..8].copy_from_slice(&2u32.to_le_bytes());
    let new_crc = crc32c::crc32c(&wrong_vid[0..16]);
    wrong_vid[16..20].copy_from_slice(&new_crc.to_le_bytes());
    std::fs::write(&dat_path, &wrong_vid).unwrap();
    match VolumeManager::open_mode(&dir, 1, false) {
        Err(VolumeError::InvalidSuperblock) => {}
        other => panic!("expected InvalidSuperblock on volume_id mismatch, got {:?}", other.map(|_| ())),
    }
    let inspect_vid_err = inspect_data_dir_read_only(&dir).unwrap_err();
    assert!(
        inspect_vid_err.contains("volume_id") || inspect_vid_err.contains("volume id"),
        "expected volume_id mismatch error from inspect, got: {}",
        inspect_vid_err
    );

    // 3. Newer FORMAT_VERSION (even if future version changes bytes 0..20) still reports UnsupportedFormat.
    let mut newer_fmt = good.clone();
    newer_fmt[20..24].copy_from_slice(&(FORMAT_VERSION + 1).to_le_bytes());
    std::fs::write(&dat_path, &newer_fmt).unwrap();
    match VolumeManager::open_mode(&dir, 1, false) {
        Err(VolumeError::UnsupportedFormat { found, supported }) => {
            assert_eq!(found, FORMAT_VERSION + 1);
            assert_eq!(supported, FORMAT_VERSION);
        }
        other => panic!("expected UnsupportedFormat, got {:?}", other.map(|_| ())),
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// P1-09: A crafted needle header with valid header CRC32C and overflowing `payload_size`
/// must never panic during open recovery, `scan_needles`, `scrub_volume`, or `inspect_volume_read_only`.
#[test]
fn overflowing_needle_payload_size_never_panics_during_recovery_scrub_or_inspect() {
    let dir = temp_dir("overflow_needle");
    {
        let vm = VolumeManager::open_mode(&dir, 1, false).unwrap();
        vm.write_needle(1, "good-key", b"hello", 1, 0, 0).unwrap();
        vm.sync_now().unwrap();
    }

    // Append a sector containing a crafted NeedleHeader with valid CRC32C and payload_size = u64::MAX - 32.
    let dat_path = dir.join("volume_0001.dat");
    let mut bytes = std::fs::read(&dat_path).unwrap();
    let mut sector = vec![0u8; SECTOR_SIZE];
    let mut hdr = NeedleHeader {
        magic: NEEDLE_MAGIC,
        header_crc32c: 0,
        payload_crc32c: 0,
        flags: 1,
        bucket_id: 1,
        key_len: 3,
        attrs_len: 0,
        key_hash: xxhash_rust::xxh3::xxh3_64(b"bad"),
        payload_size: u64::MAX - 32,
        created_at_ns: 1_700_000_000_000_000_000,
        etag_hi: 0,
        etag_lo: 0,
        reserved2: 0,
    };
    let mut raw = [0u8; 64];
    hdr.encode(&mut raw);
    hdr.header_crc32c = crc32c::crc32c(&raw[8..64]);
    hdr.encode(&mut raw);
    sector[0..64].copy_from_slice(&raw);
    sector[64..67].copy_from_slice(b"bad");
    bytes.extend_from_slice(&sector);
    std::fs::write(&dat_path, &bytes).unwrap();

    // None of these may panic on `total_len()` overflow.
    let inspect = inspect_data_dir_read_only(&dir).expect("inspect must not panic on overflow header");
    assert_eq!(inspect.volumes[0].needle_count, 1, "only the valid needle before the overflow header counts");

    let vm = VolumeManager::open_mode(&dir, 1, false).expect("open_mode must not panic on overflow header");
    let mut scanned = Vec::new();
    vm.scan_needles(|n| {
        scanned.push(n.key);
    })
    .unwrap();
    assert_eq!(scanned, vec!["good-key"]);

    let stop = AtomicBool::new(false);
    let mut good_scrub = 0usize;
    vm.scrub_volume(0, &stop, |res| {
        if matches!(res, ScrubNeedleResult::Good { .. }) {
            good_scrub += 1;
        }
    })
    .expect("scrub_volume must not panic on overflow header");
    assert_eq!(good_scrub, 1);

    let _ = std::fs::remove_dir_all(&dir);
}

/// P1-09: `AlignedBuffer::new(usize::MAX)` must panic cleanly on overflow rather than wrapping to 0
/// and calling `alloc_zeroed` with a zero-sized Layout (UB).
#[test]
fn aligned_buffer_overflow_panics_cleanly() {
    let result = std::panic::catch_unwind(|| {
        let _ = AlignedBuffer::new(usize::MAX);
    });
    match result {
        Err(payload) => {
            let msg = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("");
            assert!(
                msg.contains("AlignedBuffer capacity overflow"),
                "expected checked overflow panic message, got: {:?}",
                msg
            );
        }
        Ok(_) => panic!("AlignedBuffer::new(usize::MAX) must not succeed"),
    }
}

/// P1-11: Rolling over a volume must preserve the injected `Clock` on the new volume superblock
/// and reject `volume_id > (1 << (64 - VOLUME_SHIFT))`.
#[test]
fn volume_rollover_preserves_injected_clock_and_enforces_24bit_id_bound() {
    let dir = temp_dir("roll_clock");
    let fixed_ns = 1_888_123_456_789_000_000u64;
    let state = S3ServiceState::with_data_dir_and_clock(&dir, Arc::new(FixedClock(fixed_ns)));
    // Set tiny max_span so the second write forces roll_volume().
    state.volume_manager.read().as_ref().unwrap().set_max_span((SECTOR_SIZE * 3) as u64);
    let b_id = state.engine.write().create_bucket("roll-clock-bkt").unwrap();
    state
        .write_to_active(b_id, "k1", &vec![b'a'; SECTOR_SIZE], 1, 0, 0)
        .unwrap();
    state
        .write_to_active(b_id, "k2", &vec![b'b'; SECTOR_SIZE], 1, 0, 0)
        .unwrap();

    assert!(
        state.volume_ids().contains(&2),
        "second write should have rolled to volume 2, got {:?}",
        state.volume_ids()
    );

    let vol2_bytes = std::fs::read(dir.join("volume_0002.dat")).unwrap();
    let vol2_ts = u64::from_le_bytes(vol2_bytes[8..16].try_into().unwrap());
    assert_eq!(
        vol2_ts, fixed_ns,
        "rolled volume superblock must use injected Clock timestamp, not SystemClock"
    );

    // 24-bit volume_id bound: 1 << (64 - VOLUME_SHIFT) is the max representable volume id.
    let overflow_id = (1u32 << (64 - VOLUME_SHIFT)) + 1;
    match VolumeManager::open_mode(&dir, overflow_id, false) {
        Err(VolumeError::InvalidSuperblock) => {}
        Err(VolumeError::Io(e)) => {
            assert!(
                e.to_string().contains("volume_id") || e.to_string().contains("exceeds"),
                "unexpected error for overflowing volume_id: {}",
                e
            );
        }
        other => panic!(
            "expected error for volume_id {} exceeding 24-bit global_offset bound, got {:?}",
            overflow_id,
            other.map(|_| ())
        ),
    }

    let _ = std::fs::remove_dir_all(&dir);
}
