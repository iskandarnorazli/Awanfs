//! End-to-end integration tests for `AWAN_DIRECT_IO=1` (#903).
//!
//! Covers:
//! 1. OS-level `O_DIRECT` (Linux) / `FILE_FLAG_NO_BUFFERING` (Windows) activation and
//!    negative controls (unaligned transfer length, unaligned file offset, unaligned memory
//!    pointer, buffered fallback when unset/0, and journal remaining buffered).
//! 2. `VolumeManager` direct-I/O writes (whole-needle and streaming `NeedleWriter`) across
//!    aligned and unaligned payload sizes (0 B up to >1 MiB), verified reads, range reads,
//!    torn-tail and missing-journal crash/restart recovery, and single-byte CRC32C corruption
//!    negative controls.
//! 3. Full S3 HTTP reactor E2E (`PutObject`, `GetObject`, `Range GET`, restart recovery,
//!    and small + large direct-read CRC32C corruption negative controls) with both
//!    `AWAN_DIRECT_IO=1` and `AWAN_DIRECT_READ_MIN=0`.
//! 4. Real `awanfs` binary process crash (`kill`) and restart recovery with `AWAN_DIRECT_IO=1`.
//!
//! Each child scenario runs in a clean subprocess inheriting `AWAN_DIRECT_IO` before any
//! thread starts (zero in-process env-var races). On CI (`CI` or `GITHUB_ACTIONS` set) on
//! Linux and Windows, inability to open a direct-I/O file fails the test instead of skipping.

use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG, RANGE};
use reqwest::StatusCode;
use s3_server::direct_io::{read_exact_at, write_all_at, AlignedBuffer, AlignedFile, SECTOR_SIZE};
use s3_server::vfile::{DiskFile, FileKind};
use s3_server::{split_offset, start_s3_reactor, S3ServiceState, VolumeError, VolumeManager, AWAN_FLAG_ACTIVE};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CHILD_CASE_ENV: &str = "AWANFS_TEST_DIRECT_IO_CASE";
const CHILD_DIR_ENV: &str = "AWANFS_TEST_DIRECT_IO_DIR";
const LARGE_PAYLOAD_LEN: usize = 5 * 1024 * 1024 + 4321;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn is_ci() -> bool {
    std::env::var_os("CI").is_some() || std::env::var_os("GITHUB_ACTIONS").is_some()
}

fn next_seq() -> u64 {
    DIR_SEQ.fetch_add(1, Ordering::Relaxed)
}

fn pattern(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn probe_dir_supports_direct_io(base: &Path) -> Result<(), String> {
    use std::os::unix::fs::OpenOptionsExt;

    let probe = base.join(format!(".awanfs_direct_io_probe_{}_{}", std::process::id(), next_seq()));
    let open_res = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(libc::O_DIRECT)
        .open(&probe);

    let file = match open_res {
        Ok(f) => f,
        Err(e) => {
            let _ = std::fs::remove_file(&probe);
            if e.raw_os_error() == Some(libc::EINVAL) {
                return Err(format!("{} returned EINVAL for O_DIRECT open", base.display()));
            }
            return Err(format!("{} failed O_DIRECT open: {}", base.display(), e));
        }
    };

    let mut wbuf = AlignedBuffer::new(SECTOR_SIZE);
    wbuf[..16].copy_from_slice(b"awanfs-dio-probe");
    let mut rbuf = AlignedBuffer::new(SECTOR_SIZE);
    let io_res = write_all_at(&file, 0, &wbuf).and_then(|()| read_exact_at(&file, 0, &mut rbuf));
    drop(file);
    let _ = std::fs::remove_file(&probe);

    match io_res {
        Ok(()) if &rbuf[..16] == b"awanfs-dio-probe" => Ok(()),
        Ok(()) => Err(format!("{} O_DIRECT probe readback mismatch", base.display())),
        Err(e) => Err(format!("{} failed O_DIRECT aligned I/O: {}", base.display(), e)),
    }
}

#[cfg(target_os = "windows")]
fn probe_dir_supports_direct_io(base: &Path) -> Result<(), String> {
    use std::os::windows::fs::OpenOptionsExt;

    const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
    let probe = base.join(format!(".awanfs_direct_io_probe_{}_{}", std::process::id(), next_seq()));
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(FILE_FLAG_NO_BUFFERING)
        .open(&probe)
    {
        Ok(f) => f,
        Err(e) => {
            let _ = std::fs::remove_file(&probe);
            return Err(format!("{} failed FILE_FLAG_NO_BUFFERING open: {}", base.display(), e));
        }
    };

    let mut wbuf = AlignedBuffer::new(SECTOR_SIZE);
    wbuf[..16].copy_from_slice(b"awanfs-dio-probe");
    let mut rbuf = AlignedBuffer::new(SECTOR_SIZE);
    let io_res = write_all_at(&file, 0, &wbuf).and_then(|()| read_exact_at(&file, 0, &mut rbuf));
    drop(file);
    let _ = std::fs::remove_file(&probe);

    match io_res {
        Ok(()) if &rbuf[..16] == b"awanfs-dio-probe" => Ok(()),
        Ok(()) => Err(format!("{} FILE_FLAG_NO_BUFFERING probe readback mismatch", base.display())),
        Err(e) => Err(format!("{} failed FILE_FLAG_NO_BUFFERING aligned I/O: {}", base.display(), e)),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn probe_dir_supports_direct_io(_base: &Path) -> Result<(), String> {
    Err("AlignedFile::open_direct is only implemented for Linux O_DIRECT and Windows FILE_FLAG_NO_BUFFERING".into())
}

#[cfg(target_os = "linux")]
fn direct_io_candidate_dirs() -> Vec<PathBuf> {
    let mut candidates = vec![std::env::temp_dir()];
    if let Some(target_tmp) = option_env!("CARGO_TARGET_TMPDIR") {
        let p = PathBuf::from(target_tmp);
        if !candidates.contains(&p) {
            candidates.push(p);
        }
    }
    let manifest_tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target").join("tmp");
    if !candidates.contains(&manifest_tmp) {
        candidates.push(manifest_tmp);
    }
    let var_tmp = PathBuf::from("/var/tmp");
    if !candidates.contains(&var_tmp) {
        candidates.push(var_tmp);
    }
    candidates
}

#[cfg(not(target_os = "linux"))]
fn direct_io_candidate_dirs() -> Vec<PathBuf> {
    vec![std::env::temp_dir()]
}

/// Finds a writable non-tmpfs directory that genuinely supports OS direct I/O, and creates a
/// unique test directory inside it.
///
/// On Linux and Windows CI runners (`CI` / `GITHUB_ACTIONS` set), panics if no directory supports
/// direct I/O so CI can never silently skip this suite. Locally on a tmpfs-only Linux host (or an
/// unsupported OS), returns `None` after printing the exact probe reasons.
fn require_direct_io_dir(name: &str) -> Option<PathBuf> {
    let candidates = direct_io_candidate_dirs();

    let mut reasons = Vec::new();
    for base in candidates {
        if !base.is_dir() && std::fs::create_dir_all(&base).is_err() {
            continue;
        }
        match probe_dir_supports_direct_io(&base) {
            Ok(()) => {
                let dir = base.join(format!("awanfs_dio_{}_{}_{}", name, std::process::id(), next_seq()));
                let _ = std::fs::remove_dir_all(&dir);
                std::fs::create_dir_all(&dir).expect("create direct-io test directory");
                return Some(dir);
            }
            Err(reason) => reasons.push(reason),
        }
    }

    let detail = reasons.join("; ");
    if is_ci() && (cfg!(target_os = "linux") || cfg!(target_os = "windows")) {
        panic!("CI runner must support direct I/O without skipping: {}", detail);
    }
    eprintln!("SKIPPED direct-io test ({}): {}", name, detail);
    None
}

#[cfg(target_os = "linux")]
fn assert_os_direct_flag(file: &File, expected: bool, label: &str) {
    use std::os::unix::io::AsRawFd;

    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    assert!(flags >= 0, "fcntl(F_GETFL) failed for {}: {}", label, std::io::Error::last_os_error());
    let has_o_direct = (flags & libc::O_DIRECT) != 0;
    assert_eq!(
        has_o_direct, expected,
        "{}: expected kernel O_DIRECT flag={}, got flags={:#x}",
        label, expected, flags
    );
}

#[cfg(not(target_os = "linux"))]
fn assert_os_direct_flag(_file: &File, _expected: bool, _label: &str) {}

fn run_child_case(
    test_name: &str,
    case: &str,
    dir: &Path,
    envs: &[(&str, Option<&str>)],
    expected_marker: &str,
) {
    let mut cmd = Command::new(std::env::current_exe().expect("current test binary"));
    cmd.args(["--exact", test_name, "--nocapture", "--test-threads", "1"])
        .env(CHILD_CASE_ENV, case)
        .env(CHILD_DIR_ENV, dir)
        .env_remove("AWAN_DIRECT_IO")
        .env_remove("AWAN_DIRECT_READ_MIN");
    for &(k, v) in envs {
        match v {
            Some(val) => {
                cmd.env(k, val);
            }
            None => {
                cmd.env_remove(k);
            }
        }
    }
    let out = cmd.output().expect("spawn direct-io test child");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "child case '{}' failed (exit={:?})\n--- stdout ---\n{}\n--- stderr ---\n{}",
        case,
        out.status.code(),
        stdout,
        stderr
    );
    assert!(
        stdout.contains(expected_marker),
        "child case '{}' exited 0 without printing marker '{}'\n--- stdout ---\n{}\n--- stderr ---\n{}",
        case,
        expected_marker,
        stdout,
        stderr
    );
}

/// Flips one byte inside the stored payload of the needle at `local_offset` in `volume_0001.dat`
/// and flushes the change to disk so both cached and direct-I/O handles observe it.
fn flip_payload_byte(dat_path: &Path, local_offset: u64, key: &str, payload_byte_offset: u64) -> u8 {
    let mut f = OpenOptions::new().read(true).write(true).open(dat_path).expect("open dat for corrupt");
    let pos = local_offset + 64 + key.len() as u64 + payload_byte_offset;
    let mut orig = [0u8; 1];
    f.seek(SeekFrom::Start(pos)).unwrap();
    f.read_exact(&mut orig).unwrap();
    f.seek(SeekFrom::Start(pos)).unwrap();
    f.write_all(&[orig[0] ^ 0x5A]).unwrap();
    f.sync_all().unwrap();
    orig[0]
}

fn restore_payload_byte(dat_path: &Path, local_offset: u64, key: &str, payload_byte_offset: u64, orig: u8) {
    let mut f = OpenOptions::new().write(true).open(dat_path).expect("open dat for restore");
    let pos = local_offset + 64 + key.len() as u64 + payload_byte_offset;
    f.seek(SeekFrom::Start(pos)).unwrap();
    f.write_all(&[orig]).unwrap();
    f.sync_all().unwrap();
}

// ---------------------------------------------------------------------------
// Test 1: OS direct-I/O activation, alignment enforcement, and buffered control
// ---------------------------------------------------------------------------

fn child_align_direct_enabled(dir: &Path) {
    let raw_path = dir.join("direct_probe.dat");
    let af = AlignedFile::open_direct(&raw_path, false).expect("open_direct with AWAN_DIRECT_IO=1");
    assert!(af.is_direct_io(), "AlignedFile::open_direct must activate direct I/O when AWAN_DIRECT_IO=1");
    assert_os_direct_flag(af.file(), true, "AlignedFile direct_probe.dat");

    // Journal files must stay buffered even when AWAN_DIRECT_IO=1.
    let idx_path = dir.join("journal_probe.idx");
    let idx = DiskFile::open(&idx_path, FileKind::Journal, true).expect("open journal");
    assert!(
        !idx.main().is_direct_io(),
        "FileKind::Journal must stay buffered even with AWAN_DIRECT_IO=1"
    );
    assert_os_direct_flag(idx.main().file(), false, "Journal file");

    // VolumeManager data handle must be opened in direct-I/O mode.
    let vol_dir = dir.join("vol_active");
    std::fs::create_dir_all(&vol_dir).unwrap();
    let vm = VolumeManager::open(&vol_dir, 1).expect("open VolumeManager with AWAN_DIRECT_IO=1");
    assert!(
        vm.file().main().is_direct_io(),
        "VolumeManager data file must use direct I/O when AWAN_DIRECT_IO=1"
    );
    assert_os_direct_flag(vm.file().main().file(), true, "VolumeManager volume_0001.dat");
    drop(vm);

    // Positive control: 4096-byte aligned buffer, offset, and length succeed.
    let mut sector0 = AlignedBuffer::new(SECTOR_SIZE);
    sector0[..24].copy_from_slice(b"direct-io-aligned-sector");
    af.write_aligned_at(0, &sector0).expect("aligned write at offset 0");
    let mut sector1 = AlignedBuffer::new(SECTOR_SIZE);
    sector1[..24].copy_from_slice(b"direct-io-second-sector!");
    af.write_aligned_at(SECTOR_SIZE as u64, &sector1).expect("aligned write at offset 4096");
    af.sync_data().expect("sync direct file");

    let mut read_back = AlignedBuffer::new(SECTOR_SIZE);
    af.read_aligned_at(0, &mut read_back).expect("aligned read at offset 0");
    assert_eq!(&read_back[..], &sector0[..]);
    af.read_aligned_at(SECTOR_SIZE as u64, &mut read_back).expect("aligned read at offset 4096");
    assert_eq!(&read_back[..], &sector1[..]);

    // Negative control 1: unaligned transfer length (513 bytes) must be rejected by the OS.
    let mut aligned = AlignedBuffer::new(SECTOR_SIZE);
    let err = write_all_at(af.file(), 0, &aligned[..513])
        .expect_err("unaligned-length write must fail under O_DIRECT / FILE_FLAG_NO_BUFFERING");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::InvalidInput,
        "unaligned-length write must return InvalidInput (EINVAL / ERROR_INVALID_PARAMETER), got: {:?}",
        err
    );
    let err = read_exact_at(af.file(), 0, &mut aligned[..513])
        .expect_err("unaligned-length read must fail under O_DIRECT / FILE_FLAG_NO_BUFFERING");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::InvalidInput,
        "unaligned-length read must return InvalidInput, got: {:?}",
        err
    );

    // Negative control 2: unaligned file offset (123 bytes) with aligned 4096B buffer must fail.
    let err = write_all_at(af.file(), 123, &aligned[..SECTOR_SIZE])
        .expect_err("unaligned-offset write must fail under O_DIRECT / FILE_FLAG_NO_BUFFERING");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::InvalidInput,
        "unaligned-offset write must return InvalidInput, got: {:?}",
        err
    );
    let err = read_exact_at(af.file(), 123, &mut aligned[..SECTOR_SIZE])
        .expect_err("unaligned-offset read must fail under O_DIRECT / FILE_FLAG_NO_BUFFERING");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::InvalidInput,
        "unaligned-offset read must return InvalidInput, got: {:?}",
        err
    );

    // Negative control 3: unaligned memory pointer (ptr + 1) with aligned offset 0 and length 4096.
    // Passes `write_aligned_at` / `read_aligned_at` length & offset debug_asserts and hits the OS.
    let mut two_sectors = AlignedBuffer::new(2 * SECTOR_SIZE);
    assert_eq!((two_sectors.as_ptr() as usize) % SECTOR_SIZE, 0);
    let unaligned_slice = &two_sectors[1..1 + SECTOR_SIZE];
    assert_eq!((unaligned_slice.as_ptr() as usize) % SECTOR_SIZE, 1);
    let err = af
        .write_aligned_at(0, unaligned_slice)
        .expect_err("unaligned memory pointer write must fail under O_DIRECT / FILE_FLAG_NO_BUFFERING");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::InvalidInput,
        "unaligned pointer write must return InvalidInput, got: {:?}",
        err
    );
    let unaligned_mut = &mut two_sectors[1..1 + SECTOR_SIZE];
    let err = af
        .read_aligned_at(0, unaligned_mut)
        .expect_err("unaligned memory pointer read must fail under O_DIRECT / FILE_FLAG_NO_BUFFERING");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::InvalidInput,
        "unaligned pointer read must return InvalidInput, got: {:?}",
        err
    );

    println!("DIRECT_IO_VERIFIED=align_enabled");
}

fn child_align_buffered_control(dir: &Path) {
    let raw_path = dir.join("buffered_probe.dat");
    let af = AlignedFile::open_direct(&raw_path, false).expect("open_direct without AWAN_DIRECT_IO=1");
    assert!(
        !af.is_direct_io(),
        "AlignedFile::open_direct must stay buffered when AWAN_DIRECT_IO is unset or != 1"
    );
    assert_os_direct_flag(af.file(), false, "AlignedFile buffered_probe.dat");

    let vol_dir = dir.join("vol_buffered");
    std::fs::create_dir_all(&vol_dir).unwrap();
    let vm = VolumeManager::open(&vol_dir, 1).expect("open VolumeManager buffered");
    assert!(!vm.file().main().is_direct_io(), "VolumeManager must be buffered when AWAN_DIRECT_IO != 1");
    assert_os_direct_flag(vm.file().main().file(), false, "VolumeManager buffered volume_0001.dat");
    drop(vm);

    // Same unaligned length, offset, and pointer operations MUST succeed in buffered mode,
    // proving the InvalidInput rejections in `align_enabled` came from OS direct I/O.
    let mut two_sectors = AlignedBuffer::new(2 * SECTOR_SIZE);
    two_sectors[1..514].fill(0x3C);
    write_all_at(af.file(), 0, &two_sectors[..SECTOR_SIZE]).expect("buffered initial sector write");
    write_all_at(af.file(), 0, &two_sectors[..513]).expect("buffered unaligned-length write succeeds");
    write_all_at(af.file(), 123, &two_sectors[..SECTOR_SIZE]).expect("buffered unaligned-offset write succeeds");
    af.write_aligned_at(0, &two_sectors[1..1 + SECTOR_SIZE])
        .expect("buffered unaligned-pointer write succeeds");

    let mut check = vec![0u8; 513];
    read_exact_at(af.file(), 0, &mut check).expect("buffered unaligned-length read succeeds");
    assert_eq!(&check[..], &two_sectors[1..514]);

    println!("DIRECT_IO_VERIFIED=align_buffered");
}

#[test]
fn direct_io_alignment_and_fallback_negative_controls() {
    if let Ok(case) = std::env::var(CHILD_CASE_ENV) {
        let dir = PathBuf::from(std::env::var(CHILD_DIR_ENV).expect("CHILD_DIR_ENV"));
        match case.as_str() {
            "enabled" => child_align_direct_enabled(&dir),
            "buffered_unset" | "buffered_zero" => child_align_buffered_control(&dir),
            other => panic!("unknown child case: {}", other),
        }
        return;
    }

    let Some(dir) = require_direct_io_dir("align_neg") else {
        return;
    };
    let d_enabled = dir.join("enabled");
    let d_unset = dir.join("unset");
    let d_zero = dir.join("zero");
    std::fs::create_dir_all(&d_enabled).unwrap();
    std::fs::create_dir_all(&d_unset).unwrap();
    std::fs::create_dir_all(&d_zero).unwrap();

    run_child_case(
        "direct_io_alignment_and_fallback_negative_controls",
        "enabled",
        &d_enabled,
        &[("AWAN_DIRECT_IO", Some("1"))],
        "DIRECT_IO_VERIFIED=align_enabled",
    );
    run_child_case(
        "direct_io_alignment_and_fallback_negative_controls",
        "buffered_unset",
        &d_unset,
        &[("AWAN_DIRECT_IO", None)],
        "DIRECT_IO_VERIFIED=align_buffered",
    );
    run_child_case(
        "direct_io_alignment_and_fallback_negative_controls",
        "buffered_zero",
        &d_zero,
        &[("AWAN_DIRECT_IO", Some("0"))],
        "DIRECT_IO_VERIFIED=align_buffered",
    );

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Test 2: VolumeManager direct-I/O writes, reads, recovery, and CRC corruption
// ---------------------------------------------------------------------------

fn child_volume_manager_e2e(dir: &Path) {
    let dat_path = dir.join("volume_0001.dat");
    let idx_path = dir.join("volume_0001.idx");

    let sizes: &[(&str, usize)] = &[
        ("k-empty", 0),
        ("k-1b", 1),
        ("k-37b", 37),
        ("k-fits-sector0", 4000),
        ("k-exact-4096", SECTOR_SIZE),
        ("k-4097", SECTOR_SIZE + 1),
        ("k-16k-aligned", 4 * SECTOR_SIZE),
        ("k-70001-unaligned", 70_001),
    ];

    let mut written: Vec<(String, Vec<u8>, u64, u32)> = Vec::new();
    let saved_offset: u64;

    {
        let vm = Arc::new(VolumeManager::open(dir, 1).expect("open volume under AWAN_DIRECT_IO=1"));
        assert!(vm.file().main().is_direct_io(), "VolumeManager must be using direct I/O");
        assert_os_direct_flag(vm.file().main().file(), true, "VolumeManager open");

        for (idx, &(key, len)) in sizes.iter().enumerate() {
            let body = pattern(len, idx as u64 + 10);
            let loc = vm
                .write_needle(1, key, &body, AWAN_FLAG_ACTIVE, idx as u64 + 1, idx as u64 + 100)
                .expect("write_needle under direct I/O");
            assert!(loc.offset.is_multiple_of(SECTOR_SIZE as u64));
            assert!(loc.total_len.is_multiple_of(SECTOR_SIZE as u64));
            written.push((key.to_string(), body, loc.offset, loc.payload_crc32c));
        }

        // Also exercise streaming NeedleWriter (`begin_needle`) with irregular chunk sizes > 1 MiB.
        let streamed_key = "k-streamed-1200003";
        let streamed_body = pattern(1_200_003, 999);
        let mut writer = vm
            .begin_needle(1, streamed_key, streamed_body.len() as u64, AWAN_FLAG_ACTIVE)
            .expect("begin_needle under direct I/O");
        let chunk_plan = [1usize, 4095, 4096, 4097, 65_537, 262_144];
        let mut cursor = 0usize;
        let mut step = 0usize;
        while cursor < streamed_body.len() {
            let take = chunk_plan[step % chunk_plan.len()].min(streamed_body.len() - cursor);
            writer.write(&streamed_body[cursor..cursor + take]).expect("NeedleWriter::write");
            cursor += take;
            step += 1;
        }
        let loc = writer.finish(0xCAFE, 0xBABE).expect("NeedleWriter::finish under direct I/O");
        written.push((streamed_key.to_string(), streamed_body, loc.offset, loc.payload_crc32c));

        vm.sync_now().expect("sync_now under direct I/O");
        saved_offset = vm.offset();

        // Verify all read paths while open: cached, verified, direct aligned copy_payload,
        // streaming CRC reader, and unmapped range reads across sector boundaries.
        for (key, body, offset, expected_crc) in &written {
            let got = vm
                .read_needle_bytes(1, *offset, *expected_crc)
                .expect("read_needle_bytes");
            assert_eq!(&got[..], &body[..], "read_needle_bytes mismatch for {}", key);

            let got_verified = vm
                .read_needle_bytes_verified(1, *offset)
                .expect("read_needle_bytes_verified");
            assert_eq!(&got_verified[..], &body[..], "read_needle_bytes_verified mismatch for {}", key);

            // `copy_payload` reads through `self.file.read_aligned_at` (direct I/O handle).
            let mut copied = Vec::with_capacity(body.len());
            let copied_len = vm
                .copy_payload(*offset, *expected_crc, |piece| {
                    copied.extend_from_slice(piece);
                    Ok(())
                })
                .expect("copy_payload via aligned direct reads");
            assert_eq!(copied_len as usize, body.len());
            assert_eq!(&copied[..], &body[..], "copy_payload mismatch for {}", key);

            // Streaming CRC reader.
            let mut reader = vm
                .open_needle_payload_reader(1, *offset)
                .expect("open_needle_payload_reader");
            let mut streamed_out = Vec::new();
            reader.read_to_end(&mut streamed_out).expect("streamed read_to_end");
            assert_eq!(&streamed_out[..], &body[..], "NeedlePayloadReader mismatch for {}", key);

            // Cross-sector range reads for payloads > 4096 bytes.
            if body.len() > SECTOR_SIZE {
                let r1 = vm
                    .read_needle_range_unmapped(1, *offset, 0, 1)
                    .expect("range 0..1");
                assert_eq!(&r1[..], &body[0..1]);

                let r2 = vm
                    .read_needle_range_unmapped(1, *offset, (SECTOR_SIZE - 1) as u64, 2)
                    .expect("cross-sector range 4095..4097");
                assert_eq!(&r2[..], &body[SECTOR_SIZE - 1..SECTOR_SIZE + 1]);

                let tail_start = (body.len() - 17) as u64;
                let r3 = vm
                    .read_needle_range_unmapped(1, *offset, tail_start, 17)
                    .expect("tail range");
                assert_eq!(&r3[..], &body[body.len() - 17..]);
            }
        }
    }

    // Phase 2: Crash recovery with an unaligned 777-byte torn tail appended at EOF.
    {
        let mut f = OpenOptions::new().append(true).open(&dat_path).unwrap();
        f.write_all(&vec![0xE5u8; 777]).unwrap();
        f.sync_all().unwrap();
    }
    {
        let vm = VolumeManager::open(dir, 1).expect("reopen after unaligned torn tail under direct I/O");
        assert!(vm.file().main().is_direct_io(), "reopened VolumeManager must keep direct I/O");
        assert_eq!(vm.offset(), saved_offset, "unaligned torn tail must be trimmed to saved_offset");
        assert_eq!(std::fs::metadata(&dat_path).unwrap().len(), saved_offset);
    }

    // Phase 3: Crash recovery with a full 4096-byte corrupt sector at EOF AND missing .idx journal
    // (forces `AlignedScanWindow` direct-I/O reads to CRC32C-verify every unjournaled payload).
    {
        let mut f = OpenOptions::new().append(true).open(&dat_path).unwrap();
        f.write_all(&vec![0xDEu8; SECTOR_SIZE]).unwrap();
        f.sync_all().unwrap();
        std::fs::remove_file(&idx_path).expect("remove journal to force full direct-I/O CRC scan");
    }
    {
        let vm = VolumeManager::open(dir, 1).expect("reopen after missing journal + corrupt tail sector");
        assert!(vm.file().main().is_direct_io(), "direct I/O active after missing-journal recovery");
        assert_eq!(vm.offset(), saved_offset, "corrupt 4096B tail sector must be truncated");
        assert_eq!(std::fs::metadata(&dat_path).unwrap().len(), saved_offset);
        let expected_verified_bytes: u64 = written.iter().map(|(_, b, _, _)| b.len() as u64).sum();
        assert_eq!(
            vm.payload_verified_at_open(),
            expected_verified_bytes,
            "every unjournaled needle payload byte must be CRC-verified via direct-I/O scan at boot"
        );

        let mut recovered_keys = Vec::new();
        vm.recover_needles(|_, key, _, _, _, _, _, _| recovered_keys.push(key))
            .expect("recover_needles");
        let expected_keys: Vec<String> = written.iter().map(|(k, _, _, _)| k.clone()).collect();
        assert_eq!(recovered_keys, expected_keys);

        // Corrupt 1 byte inside the 70001-byte needle and verify CRC32C rejection across all paths.
        let (target_key, _, target_offset, target_crc) = written
            .iter()
            .find(|(k, _, _, _)| k == "k-70001-unaligned")
            .expect("target needle");
        let orig = flip_payload_byte(&dat_path, *target_offset, target_key, 12_345);

        let err = vm
            .read_needle_bytes(1, *target_offset, *target_crc)
            .expect_err("read_needle_bytes must reject corrupted byte");
        assert!(
            matches!(err, VolumeError::CrcMismatch { expected, actual } if expected == *target_crc && actual != expected),
            "expected VolumeError::CrcMismatch from read_needle_bytes, got: {:?}",
            err
        );

        let err = vm
            .copy_payload(*target_offset, *target_crc, |_| Ok(()))
            .expect_err("copy_payload (direct aligned read) must reject corrupted byte");
        assert!(
            matches!(err, VolumeError::CrcMismatch { expected, actual } if expected == *target_crc && actual != expected),
            "expected VolumeError::CrcMismatch from copy_payload, got: {:?}",
            err
        );

        let err = vm
            .read_needle_unmapped_verified(1, *target_offset)
            .expect_err("read_needle_unmapped_verified must reject corrupted byte");
        assert!(
            matches!(err, VolumeError::CrcMismatch { expected, actual } if expected == *target_crc && actual != expected),
            "expected VolumeError::CrcMismatch from read_needle_unmapped_verified, got: {:?}",
            err
        );

        // Leave the byte corrupted, drop vm, remove journal, and verify boot recovery refuses the
        // corrupted needle while keeping all earlier intact needles.
        drop(vm);
        let _ = std::fs::remove_file(&idx_path);
        let vm_after_corrupt = VolumeManager::open(dir, 1).expect("reopen with corrupted unjournaled needle");
        let mut keys_after = Vec::new();
        vm_after_corrupt
            .recover_needles(|_, key, _, _, _, _, _, _| keys_after.push(key))
            .expect("recover_needles after corruption");
        assert!(
            !keys_after.contains(target_key),
            "corrupted unjournaled needle '{}' must not be recovered; got {:?}",
            target_key,
            keys_after
        );
        assert_eq!(
            keys_after.len(),
            7,
            "all 7 intact needles before the corrupted one must still recover: {:?}",
            keys_after
        );
        drop(vm_after_corrupt);

        // Restore byte (for completeness / no-warning use of orig).
        let _ = orig;
    }

    println!("DIRECT_IO_VERIFIED=volume_manager");
}

#[test]
fn direct_io_volume_manager_put_get_restart_and_crc_corruption() {
    if std::env::var(CHILD_CASE_ENV).ok().as_deref() == Some("volume_manager") {
        let dir = PathBuf::from(std::env::var(CHILD_DIR_ENV).expect("CHILD_DIR_ENV"));
        child_volume_manager_e2e(&dir);
        return;
    }

    let Some(dir) = require_direct_io_dir("vol_e2e") else {
        return;
    };
    run_child_case(
        "direct_io_volume_manager_put_get_restart_and_crc_corruption",
        "volume_manager",
        &dir,
        &[("AWAN_DIRECT_IO", Some("1"))],
        "DIRECT_IO_VERIFIED=volume_manager",
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Test 3: Full S3 HTTP reactor E2E with AWAN_DIRECT_IO=1 & AWAN_DIRECT_READ_MIN=0
// ---------------------------------------------------------------------------

async fn child_s3_http_e2e_async(dir: &Path) {
    let client = reqwest::Client::new();
    let bucket = "direct-io-http-bkt";

    let objects: Vec<(&str, Vec<u8>)> = vec![
        ("empty.bin", Vec::new()),
        ("tiny-1b.bin", pattern(1, 21)),
        ("small-unaligned.bin", pattern(137, 22)),
        ("sector-exact-4096.bin", pattern(SECTOR_SIZE, 23)),
        ("sector-plus-one-4097.bin", pattern(SECTOR_SIZE + 1, 24)),
        ("multi-sector-65537.bin", pattern(65_537, 25)),
        ("large-streamed.bin", pattern(LARGE_PAYLOAD_LEN, 26)),
    ];

    let mut etags: Vec<(String, String)> = Vec::new();

    // Phase 1: PUT, GET, and Range GET with AWAN_DIRECT_IO=1 and AWAN_DIRECT_READ_MIN=0.
    {
        let mut raw_state = S3ServiceState::with_data_dir(dir);
        raw_state.auth.allow_anonymous = true;
        let state = Arc::new(raw_state);
        assert_eq!(
            state.direct_read_min.load(Ordering::SeqCst),
            0,
            "AWAN_DIRECT_READ_MIN=0 must configure direct_read_min=0"
        );
        {
            let vm = state.volume_manager.read().clone().expect("active volume manager");
            assert!(
                vm.file().main().is_direct_io(),
                "S3ServiceState active volume must use direct I/O under AWAN_DIRECT_IO=1"
            );
            assert_os_direct_flag(vm.file().main().file(), true, "S3ServiceState phase 1 volume");
        }

        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&state)).await.expect("start reactor");
        let base_url = format!("http://{}", handle.local_addr);

        let res = client.put(format!("{}/{}", base_url, bucket)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "CreateBucket");

        for (key, payload) in &objects {
            let res = client
                .put(format!("{}/{}/{}", base_url, bucket, key))
                .header(CONTENT_LENGTH, payload.len().to_string())
                .body(payload.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK, "PutObject {}", key);
            let etag = res.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
            etags.push(((*key).to_string(), etag));
        }

        // Drop in-memory payload cache so every GET reads from disk.
        state.payload_cache.clear();

        for ((key, payload), (_, etag)) in objects.iter().zip(etags.iter()) {
            let res = client.get(format!("{}/{}/{}", base_url, bucket, key)).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "GetObject {}", key);
            assert_eq!(res.headers().get(ETAG).unwrap().to_str().unwrap(), etag.as_str());
            assert_eq!(
                res.headers().get(CONTENT_LENGTH).unwrap().to_str().unwrap(),
                payload.len().to_string()
            );
            let got = res.bytes().await.unwrap();
            assert!(got[..] == payload[..], "GetObject body mismatch for {}", key);
        }

        // Range GETs across sector and streaming-chunk boundaries.
        let range_cases: &[(&str, &[(u64, u64)])] = &[
            ("sector-exact-4096.bin", &[(0, 0), (0, 4095), (100, 4095)]),
            ("sector-plus-one-4097.bin", &[(0, 0), (4095, 4096), (4096, 4096), (13, 4096)]),
            ("multi-sector-65537.bin", &[(0, 4095), (4095, 8193), (65_000, 65_536)]),
            (
                "large-streamed.bin",
                &[
                    (0, 0),
                    (0, 4095),
                    (4095, 4096),
                    ((1 << 20) - 1, (1 << 20) + 4097),
                    (LARGE_PAYLOAD_LEN as u64 - 129, LARGE_PAYLOAD_LEN as u64 - 1),
                ],
            ),
        ];
        for &(key, ranges) in range_cases {
            let payload = &objects.iter().find(|(k, _)| *k == key).unwrap().1;
            for &(a, b) in ranges {
                let res = client
                    .get(format!("{}/{}/{}", base_url, bucket, key))
                    .header(RANGE, format!("bytes={}-{}", a, b))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT, "Range GET {} {}-{}", key, a, b);
                assert_eq!(
                    res.headers().get(CONTENT_RANGE).unwrap().to_str().unwrap(),
                    format!("bytes {}-{}/{}", a, b, payload.len())
                );
                let got = res.bytes().await.unwrap();
                assert!(
                    got[..] == payload[a as usize..=b as usize],
                    "Range GET {} {}-{} bytes mismatch",
                    key,
                    a,
                    b
                );
            }
        }

        handle.shutdown_gracefully(Duration::from_secs(5)).await;
    }

    // Phase 2: Restart S3ServiceState on the same data directory, verify durability and
    // corrupt-byte CRC32C negative controls on both small and large direct-read paths.
    {
        let mut raw_state = S3ServiceState::with_data_dir(dir);
        raw_state.auth.allow_anonymous = true;
        let state = Arc::new(raw_state);
        {
            let vm = state.volume_manager.read().clone().expect("reopened volume manager");
            assert!(
                vm.file().main().is_direct_io(),
                "reopened S3ServiceState volume must still use direct I/O"
            );
            assert_os_direct_flag(vm.file().main().file(), true, "S3ServiceState phase 2 volume");
        }

        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, Arc::clone(&state)).await.expect("restart reactor");
        let base_url = format!("http://{}", handle.local_addr);

        for ((key, payload), (_, etag)) in objects.iter().zip(etags.iter()) {
            let res = client.get(format!("{}/{}/{}", base_url, bucket, key)).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "post-restart GetObject {}", key);
            assert_eq!(res.headers().get(ETAG).unwrap().to_str().unwrap(), etag.as_str());
            let got = res.bytes().await.unwrap();
            assert!(got[..] == payload[..], "post-restart body mismatch for {}", key);
        }

        // Post-restart Range GET on large direct-read object.
        let large_payload = &objects.iter().find(|(k, _)| *k == "large-streamed.bin").unwrap().1;
        let r = client
            .get(format!("{}/{}/large-streamed.bin", base_url, bucket))
            .header(RANGE, "bytes=4095-8193")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
        assert!(r.bytes().await.unwrap()[..] == large_payload[4095..=8193]);

        let dat_path = dir.join("volume_0001.dat");
        let b_id = state.engine.read().lookup_bucket(bucket).expect("lookup bucket");

        // Corrupt-byte negative control A: small/medium object (<= 4 MiB) returns 500 + counts failure.
        {
            let key = "multi-sector-65537.bin";
            let (_, local) = split_offset(state.engine.read().get_object(b_id, key.as_bytes()).unwrap().vol_offset);
            let failures_before = state.read_checksum_failures.load(Ordering::SeqCst);
            let orig = flip_payload_byte(&dat_path, local, key, 10_000);
            state.payload_cache.clear();

            let res = client.get(format!("{}/{}/{}", base_url, bucket, key)).send().await.unwrap();
            assert_eq!(
                res.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "corrupted small object must return 500 Internal Server Error"
            );
            assert_eq!(
                state.read_checksum_failures.load(Ordering::SeqCst),
                failures_before + 1,
                "read_checksum_failures must increment on corrupted small object"
            );

            restore_payload_byte(&dat_path, local, key, 10_000, orig);
            let restored = client.get(format!("{}/{}/{}", base_url, bucket, key)).send().await.unwrap();
            assert_eq!(restored.status(), StatusCode::OK);
            let expected = &objects.iter().find(|(k, _)| *k == key).unwrap().1;
            assert!(restored.bytes().await.unwrap()[..] == expected[..]);
        }

        // Corrupt-byte negative control B: large object (> 4 MiB) streamed with direct_read_min=0
        // (O_DIRECT / FILE_FLAG_NO_BUFFERING aligned reads) cuts transfer and increments failure count.
        {
            let key = "large-streamed.bin";
            let (_, local) = split_offset(state.engine.read().get_object(b_id, key.as_bytes()).unwrap().vol_offset);
            let failures_before = state.read_checksum_failures.load(Ordering::SeqCst);
            let corrupt_at = 2 * 1024 * 1024 + 17;
            let orig = flip_payload_byte(&dat_path, local, key, corrupt_at);

            let res = client.get(format!("{}/{}/{}", base_url, bucket, key)).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "streaming headers precede checksum check");
            if let Ok(body) = res.bytes().await {
                assert!(
                    body.len() < LARGE_PAYLOAD_LEN,
                    "corrupted direct-read streamed object must be cut short, got all {} bytes",
                    body.len()
                );
            }
            assert_eq!(
                state.read_checksum_failures.load(Ordering::SeqCst),
                failures_before + 1,
                "read_checksum_failures must increment on corrupted large direct-read object"
            );

            restore_payload_byte(&dat_path, local, key, corrupt_at, orig);
            let restored = client.get(format!("{}/{}/{}", base_url, bucket, key)).send().await.unwrap();
            assert_eq!(restored.status(), StatusCode::OK);
            assert!(restored.bytes().await.unwrap()[..] == large_payload[..]);
        }

        handle.shutdown_gracefully(Duration::from_secs(5)).await;
    }

    println!("DIRECT_IO_VERIFIED=s3_http_e2e");
}

#[test]
fn direct_io_s3_http_put_get_range_restart_and_crc_e2e() {
    if std::env::var(CHILD_CASE_ENV).ok().as_deref() == Some("s3_http_e2e") {
        let dir = PathBuf::from(std::env::var(CHILD_DIR_ENV).expect("CHILD_DIR_ENV"));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build tokio runtime");
        rt.block_on(child_s3_http_e2e_async(&dir));
        return;
    }

    let Some(dir) = require_direct_io_dir("s3_http") else {
        return;
    };
    run_child_case(
        "direct_io_s3_http_put_get_range_restart_and_crc_e2e",
        "s3_http_e2e",
        &dir,
        &[("AWAN_DIRECT_IO", Some("1")), ("AWAN_DIRECT_READ_MIN", Some("0"))],
        "DIRECT_IO_VERIFIED=s3_http_e2e",
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Test 4: Real `awanfs` binary process crash & restart with AWAN_DIRECT_IO=1
// ---------------------------------------------------------------------------

struct BinaryServer {
    child: Child,
    url: String,
    log_path: PathBuf,
}

impl BinaryServer {
    async fn start(data_dir: &Path, log_name: &str) -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral port")
            .local_addr()
            .unwrap()
            .port();
        let log_path = data_dir.join(log_name);
        let log_out = File::create(&log_path).expect("create server log file");
        let log_err = log_out.try_clone().expect("clone server log file");

        let mut child = Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "--port",
                &port.to_string(),
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--allow-anonymous",
            ])
            .env("AWAN_DIRECT_IO", "1")
            .env("AWAN_DIRECT_READ_MIN", "0")
            .stdout(Stdio::from(log_out))
            .stderr(Stdio::from(log_err))
            .spawn()
            .expect("spawn awanfs binary");

        let url = format!("http://127.0.0.1:{}", port);
        let c = reqwest::Client::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if c.get(format!("{}/", url)).send().await.is_ok() {
                return Self { child, url, log_path };
            }
            if let Ok(Some(status)) = child.try_wait() {
                let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                panic!("awanfs exited early ({:?}) under AWAN_DIRECT_IO=1:\n{}", status, log);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = child.kill();
        let _ = child.wait();
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        panic!("awanfs did not start on port {} under AWAN_DIRECT_IO=1:\n{}", port, log);
    }

    fn crash_kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for BinaryServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(target_os = "linux")]
fn assert_child_process_has_o_direct_volume_fd(pid: u32, expected_dat: &Path) {
    let fd_dir = PathBuf::from(format!("/proc/{}/fd", pid));
    let expected_canon = std::fs::canonicalize(expected_dat).unwrap_or_else(|_| expected_dat.to_path_buf());
    let mut matched_fds = Vec::new();
    let mut saw_o_direct = false;

    for entry in std::fs::read_dir(&fd_dir).expect("read /proc/<pid>/fd") {
        let entry = entry.expect("fd dir entry");
        let Ok(target) = std::fs::read_link(entry.path()) else {
            continue;
        };
        let target_canon = std::fs::canonicalize(&target).unwrap_or(target);
        if target_canon != expected_canon {
            continue;
        }
        let fd_name = entry.file_name();
        let fdinfo_path = PathBuf::from(format!("/proc/{}/fdinfo/{}", pid, fd_name.to_string_lossy()));
        let fdinfo = std::fs::read_to_string(&fdinfo_path).expect("read /proc/<pid>/fdinfo/<fd>");
        let flags_line = fdinfo
            .lines()
            .find(|l| l.starts_with("flags:"))
            .expect("fdinfo flags line");
        let octal_str = flags_line.trim_start_matches("flags:").trim();
        let flags = u64::from_str_radix(octal_str, 8).expect("parse octal fdinfo flags");
        let has_direct = (flags & (libc::O_DIRECT as u64)) != 0;
        matched_fds.push((fd_name.to_string_lossy().into_owned(), flags, has_direct));
        if has_direct {
            saw_o_direct = true;
        }
    }

    assert!(
        saw_o_direct,
        "expected live awanfs pid {} to hold an O_DIRECT fd on {}, saw fds: {:?}",
        pid,
        expected_canon.display(),
        matched_fds
    );
}

#[cfg(not(target_os = "linux"))]
fn assert_child_process_has_o_direct_volume_fd(_pid: u32, _expected_dat: &Path) {}

#[tokio::test]
async fn direct_io_binary_process_crash_and_restart_e2e() {
    let Some(dir) = require_direct_io_dir("bin_e2e") else {
        return;
    };
    let c = reqwest::Client::new();
    let bucket = "direct-io-bin-bkt";

    let specs: &[(&str, usize)] = &[
        ("bin-empty", 0),
        ("bin-1b", 1),
        ("bin-513b", 513),
        ("bin-4096b", SECTOR_SIZE),
        ("bin-4097b", SECTOR_SIZE + 1),
        ("bin-65537b", 65_537),
        ("bin-large", LARGE_PAYLOAD_LEN),
    ];
    let mut stored: Vec<(String, Vec<u8>, String)> = Vec::new();

    // Run 1: write objects via the real binary with AWAN_DIRECT_IO=1, verify GET + Range, then kill.
    {
        let mut srv = BinaryServer::start(&dir, "server_run1.log").await;
        let res = c.put(format!("{}/{}", srv.url, bucket)).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "CreateBucket");

        for (i, &(key, len)) in specs.iter().enumerate() {
            let body = pattern(len, i as u64 + 100);
            let res = c
                .put(format!("{}/{}/{}", srv.url, bucket, key))
                .header(CONTENT_LENGTH, body.len().to_string())
                .body(body.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK, "PUT {}", key);
            let etag = res.headers().get(ETAG).unwrap().to_str().unwrap().to_string();
            stored.push((key.to_string(), body, etag));
        }

        assert_child_process_has_o_direct_volume_fd(srv.child.id(), &dir.join("volume_0001.dat"));

        // Range GET before crash across sector boundary.
        let large = &stored.iter().find(|(k, _, _)| k == "bin-large").unwrap().1;
        let r = c
            .get(format!("{}/{}/bin-large", srv.url, bucket))
            .header(RANGE, "bytes=4095-8193")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
        assert!(r.bytes().await.unwrap()[..] == large[4095..=8193]);

        srv.crash_kill();
        assert!(srv.log_path.is_file());
    }

    // Run 2: restart the real binary on the same data dir with AWAN_DIRECT_IO=1, verify recovery
    // and append a new object after restart.
    {
        let mut srv = BinaryServer::start(&dir, "server_run2.log").await;
        assert_child_process_has_o_direct_volume_fd(srv.child.id(), &dir.join("volume_0001.dat"));
        for (key, body, etag) in &stored {
            let res = c.get(format!("{}/{}/{}", srv.url, bucket, key)).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "GET {} after crash/restart", key);
            assert_eq!(res.headers().get(ETAG).unwrap().to_str().unwrap(), etag.as_str());
            let got = res.bytes().await.unwrap();
            assert!(got[..] == body[..], "bytes mismatch for {} after crash/restart", key);
        }

        // Range GET after restart on both sector-boundary small and large objects.
        let small = &stored.iter().find(|(k, _, _)| k == "bin-4097b").unwrap().1;
        let r1 = c
            .get(format!("{}/{}/bin-4097b", srv.url, bucket))
            .header(RANGE, "bytes=4095-4096")
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
        assert!(r1.bytes().await.unwrap()[..] == small[4095..=4096]);

        let large = &stored.iter().find(|(k, _, _)| k == "bin-large").unwrap().1;
        let r2 = c
            .get(format!("{}/{}/bin-large", srv.url, bucket))
            .header(RANGE, format!("bytes={}-{}", (1 << 20) - 7, (1 << 20) + 4099))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::PARTIAL_CONTENT);
        assert!(r2.bytes().await.unwrap()[..] == large[(1 << 20) - 7..=(1 << 20) + 4099]);

        // Append a new object after recovery under AWAN_DIRECT_IO=1 and read it back.
        let post_body = pattern(9999, 777);
        let put = c
            .put(format!("{}/{}/post-restart-obj", srv.url, bucket))
            .body(post_body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK, "PUT after restart");
        let get = c
            .get(format!("{}/{}/post-restart-obj", srv.url, bucket))
            .send()
            .await
            .unwrap();
        assert_eq!(get.status(), StatusCode::OK, "GET after restart PUT");
        assert!(get.bytes().await.unwrap()[..] == post_body[..]);

        srv.crash_kill();
    }

    let _ = std::fs::remove_dir_all(&dir);
}
