//! awan-storage/server/src/volume.rs
//! 32 GiB WORM Needle Volume Slab Storage Engine and Crash Recovery Journal (#470)

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use crate::clock::{Clock, SystemClock};
use bytes::Bytes;
use memmap2::Mmap;
use parking_lot::{Condvar, Mutex, RwLock};
use xxhash_rust::xxh3::xxh3_64;

pub use crate::direct_io::SECTOR_SIZE;
use crate::direct_io::AlignedBuffer;
use crate::vfile::{DiskFs, FileKind, VolFile, VolFs};
use crate::work::WorkCounters;

pub const NEEDLE_MAGIC: u32 = 0x41574E33; // "AWN3"
pub const SUPERBLOCK_MAGIC: u32 = 0x53555042; // "SUPB"

/// On-disk format of volumes, journals and manifests (#50, owner decision 20), stored in the
/// superblock at bytes 20..24. Volumes written before the field existed hold 0 there and are
/// format 1. A newer version is refused, an older one read as it is; nothing is upgraded in
/// place. Layout: FORMAT.md.
pub const FORMAT_VERSION: u32 = 4;

/// The format a superblock records (0 = written before the field, i.e. format 1).
pub fn superblock_format(super_buf: &[u8]) -> u32 {
    match u32::from_le_bytes(super_buf[20..24].try_into().unwrap()) {
        0 => 1,
        v => v,
    }
}
pub const MAX_VOLUME_SPAN: u64 = 32 * 1024 * 1024 * 1024; // 32 GiB WORM Needle Volume (#470)

/// Object locations in the index are global: the volume number in the bits above
/// `VOLUME_SHIFT`, the offset inside the volume below. Volume 1's global offsets equal its
/// local ones. 2^40 bytes per slot is far more than `MAX_VOLUME_SPAN` (#37).
pub const VOLUME_SHIFT: u32 = 40;

/// Maximum volume id representable in a 64-bit global offset (`(volume_id - 1) << VOLUME_SHIFT`).
pub const MAX_VOLUME_ID: u32 = 1u32 << (64 - VOLUME_SHIFT);

pub fn global_offset(volume_id: u32, offset: u64) -> u64 {
    ((volume_id.saturating_sub(1) as u64) << VOLUME_SHIFT) | offset
}

/// (volume id, offset inside the volume) of a global offset.
pub fn split_offset(global: u64) -> (u32, u64) {
    ((global >> VOLUME_SHIFT) as u32 + 1, global & ((1u64 << VOLUME_SHIFT) - 1))
}

#[derive(Debug)]
pub enum VolumeError {
    Io(io::Error),
    InvalidMagic { expected: u32, actual: u32 },
    HeaderCrcMismatch { expected: u32, actual: u32 },
    CrcMismatch { expected: u32, actual: u32 },
    InvalidSuperblock,
    TornNeedleAtOffset(u64),
    CorruptIndex,
    /// The needle would end past the volume span; nothing was written.
    VolumeFull { offset: u64, len: u64 },
    /// Written by a newer AwanFS; this one reads formats up to `supported` (#50).
    UnsupportedFormat { found: u32, supported: u32 },
    /// The needle is whole in the volume, and a later step failed: its journal append (#184).
    /// Recovery will replay the record, so the caller indexes it as it would on success
    /// (owner decision 4B, 2026-11-16) and still answers an error.
    AfterRecord { loc: NeedleLocation, flags: u16, cause: String },
}

impl std::fmt::Display for VolumeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            VolumeError::UnsupportedFormat { found, supported } => write!(
                f,
                "on-disk format {} was written by a newer AwanFS; this version reads formats up to {}",
                found, supported
            ),
            other => write!(f, "{:?}", other),
        }
    }
}

impl From<io::Error> for VolumeError {
    fn from(err: io::Error) -> Self {
        VolumeError::Io(err)
    }
}

/// Needle flags that require volume format >= 2 (`FORMAT.md`).
pub(crate) const FORMAT_2_FLAGS: u16 = crate::meta_index::FLAG_COMPRESSED
    | crate::meta_index::FLAG_VERSIONED
    | crate::meta_index::FLAG_NULL_ID
    | crate::meta_index::FLAG_VERSION_DELETE;

/// Oldest volume format that may hold a needle with `flags` and optional attributes block.
pub(crate) fn needed_format_for_flags(flags: u16, has_attrs: bool) -> u32 {
    if has_attrs || flags & (crate::meta_index::FLAG_ATTRS | crate::meta_index::FLAG_ATTR_UPDATE) != 0 {
        3
    } else if flags & FORMAT_2_FLAGS != 0 {
        2
    } else {
        1
    }
}

/// True when an encoded attributes block carries `TAG_SSE` v3 (`AWE2`, #881), which requires
/// volume format 4 so older format-3 servers refuse the volume cleanly at startup (Decision 20).
pub(crate) fn attrs_needs_format_4(attrs: &[u8]) -> bool {
    crate::attrs::Attrs::raw_tag_value(attrs, crate::attrs::TAG_SSE)
        .is_some_and(|raw| raw.first().copied().unwrap_or(0) >= crate::sse::SSE_ATTR_VERSION_V3)
}

fn is_reflink_permanent_unsupported(e: &io::Error) -> bool {
    if e.kind() == io::ErrorKind::Unsupported {
        return true;
    }
    #[cfg(unix)]
    {
        #[allow(unreachable_patterns)]
        if matches!(e.raw_os_error(), Some(libc::EOPNOTSUPP | libc::ENOTSUP | libc::EXDEV)) {
            return true;
        }
    }
    false
}

fn is_reflink_per_call_fallback(e: &io::Error) -> bool {
    if matches!(e.kind(), io::ErrorKind::StorageFull | io::ErrorKind::InvalidInput) {
        return true;
    }
    #[cfg(unix)]
    {
        if matches!(e.raw_os_error(), Some(libc::ENOSPC | libc::EINVAL | libc::EBUSY)) {
            return true;
        }
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeedleLocation {
    pub volume_id: u32,
    pub offset: u64,
    pub total_len: u64,
    pub payload_size: u64,
    pub payload_crc32c: u32,
    /// Write sequence number; `VolumeManager::make_durable(seq)` waits until it is on disk.
    pub seq: u64,
}

/// Size of the pieces a streamed needle is written in.
pub const STREAM_CHUNK: usize = 1 << 20;

/// Sequential aligned read batch size for `VolumeManager::scan_needles` and `open_with` (#324, Decision 7A).
const SCAN_BATCH_BYTES: usize = 1 << 20;

/// Reusable 1 MiB sector-aligned read window for sequential volume scans.
struct AlignedScanWindow<'a, F: VolFile> {
    file: &'a F,
    file_len: u64,
    work: Option<&'a WorkCounters>,
    buf: AlignedBuffer,
    buf_start: u64,
    buf_len: usize,
    /// When set, the next refill reads at most this many bytes (at least what is needed).
    next_refill_cap: Option<usize>,
}

/// What the open reads after a large journaled needle whose payload it skips (#412): the next
/// header and its key, not a whole scan batch of the next payload.
const SKIP_REFILL_BYTES: usize = 64 * 1024;

impl<'a, F: VolFile> AlignedScanWindow<'a, F> {
    fn new(file: &'a F, file_len: u64, work: Option<&'a WorkCounters>) -> Self {
        Self {
            file,
            file_len,
            work,
            buf: AlignedBuffer::new(SCAN_BATCH_BYTES),
            buf_start: 0,
            buf_len: 0,
            next_refill_cap: None,
        }
    }

    /// The next refill reads at most `cap` bytes, or what it needs if more.
    fn cap_next_refill(&mut self, cap: usize) {
        self.next_refill_cap = Some(cap);
    }

    fn count_read(&self) {
        if let Some(work) = self.work {
            work.disk_read();
        }
    }

    /// Returns at least `need_bytes` sector-aligned bytes starting at `offset`, refilling up to
    /// `SCAN_BATCH_BYTES` clamped to whole sectors inside `file_len`.
    /// Returns `Ok(None)` only at EOF/overflow; propagates underlying read I/O errors.
    fn read_at(&mut self, offset: u64, need_bytes: usize) -> Result<Option<&[u8]>, io::Error> {
        debug_assert_eq!(offset % SECTOR_SIZE as u64, 0);
        debug_assert!(need_bytes > 0 && need_bytes.is_multiple_of(SECTOR_SIZE));
        if need_bytes > self.buf.len() {
            self.buf = AlignedBuffer::new(need_bytes);
            self.buf_len = 0;
        }
        let Some(end) = offset.checked_add(need_bytes as u64) else {
            return Ok(None);
        };
        if end > self.file_len {
            return Ok(None);
        }
        if offset >= self.buf_start && end <= self.buf_start + self.buf_len as u64 {
            let start = (offset - self.buf_start) as usize;
            return Ok(Some(&self.buf[start..start + need_bytes]));
        }

        let avail_bytes = ((self.file_len - offset) / SECTOR_SIZE as u64) * SECTOR_SIZE as u64;
        if avail_bytes < need_bytes as u64 {
            return Ok(None);
        }
        let cap = self.next_refill_cap.take().map_or(self.buf.len(), |c| c.max(need_bytes));
        let to_read = (self.buf.len().min(cap) as u64).min(avail_bytes) as usize;
        self.buf_len = 0;
        self.count_read();
        if let Err(e) = self.file.read_aligned_at(offset, &mut self.buf[..to_read]) {
            if to_read > need_bytes && e.kind() == io::ErrorKind::UnexpectedEof {
                self.count_read();
                self.file.read_aligned_at(offset, &mut self.buf[..need_bytes])?;
                self.buf_start = offset;
                self.buf_len = need_bytes;
                return Ok(Some(&self.buf[..need_bytes]));
            }
            return Err(e);
        }
        self.buf_start = offset;
        self.buf_len = to_read;
        Ok(Some(&self.buf[..need_bytes]))
    }
}

/// How far a growing volume's file is extended at a time (#178): `AWAN_VOLUME_GROWTH_STEP` in
/// bytes, for measurements, or 256 MiB.
pub const DEFAULT_GROWTH_STEP: u64 = 256 * 1024 * 1024;

fn growth_step_from_env() -> u64 {
    std::env::var("AWAN_VOLUME_GROWTH_STEP")
        .ok()
        .and_then(|v| crate::memory::parse_size(&v))
        .filter(|&n| n >= SECTOR_SIZE as u64)
        .map(|n| n / SECTOR_SIZE as u64 * SECTOR_SIZE as u64)
        .unwrap_or(DEFAULT_GROWTH_STEP)
}

/// A needle being written as its payload arrives; see `VolumeManager::begin_needle`.
pub struct NeedleWriter<Fs: VolFs = DiskFs> {
    vm: Arc<VolumeManager<Fs>>,
    bucket_id: u16,
    key: String,
    flags: u16,
    offset: u64,
    total_len: u64,
    payload_size: u64,
    attrs_len: u16,
    /// Where the payload starts in the needle image: after the header, key and attributes.
    data_start: u64,
    written: u64,
    crc: u32,
    /// Sector 0 of the needle: header, key, start of the payload. Written last.
    first: AlignedBuffer,
    /// The piece of the needle image starting at `chunk_start`.
    chunk: AlignedBuffer,
    chunk_start: u64,
    chunk_fill: usize,
    /// Creation time for the header; now when unset (a version id, #31).
    created_at: Option<u64>,
    /// Where the writer is: `crate::fsm::needle_step` decides every move (STATE_MACHINES.md).
    state: crate::fsm::NeedleState,
    /// Tracks the streaming buffers held in memory while this writer is open.
    _inflight: crate::work::InflightGuard,
}

fn refused(r: crate::fsm::Refusal, what: &str) -> VolumeError {
    let kind = if r.status == 400 { std::io::ErrorKind::InvalidInput } else { std::io::ErrorKind::Other };
    VolumeError::Io(std::io::Error::new(kind, what.to_string()))
}

impl<Fs: VolFs> NeedleWriter<Fs> {
    /// The needle's creation time (header bytes 36..44): a version's id (#31).
    pub fn set_created_at(&mut self, ns: u64) {
        self.created_at = Some(ns);
    }

    pub fn volume(&self) -> &Arc<VolumeManager<Fs>> {
        &self.vm
    }

    /// The header flags. The header is written last, so a streamed PUT sets them when it
    /// commits, from the bucket's versioning status at that moment (#154).
    pub fn set_flags(&mut self, flags: u16) {
        // A writer started with an attributes block keeps saying so (#150).
        let attrs = if self.attrs_len > 0 { crate::meta_index::FLAG_ATTRS } else { 0 };
        self.flags = flags | attrs;
    }

    /// Replaces the needle's encoded attributes block with an equal-length block before `finish()`
    /// writes sector 0 (the needle header). Used by streamed `PutObject` to re-bind `TAG_SSE v3`
    /// to the final committed `version_id` under the per-key lock (#881).
    pub fn update_attrs(&mut self, new_attrs: &[u8]) -> Result<(), VolumeError> {
        if new_attrs.len() != self.attrs_len as usize {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "updated attributes block length must match reserved attrs_len",
            )));
        }
        if new_attrs.is_empty() {
            return Ok(());
        }
        if matches!(self.state, crate::fsm::NeedleState::Failed | crate::fsm::NeedleState::Committed) {
            return Err(VolumeError::Io(io::Error::other("cannot update attrs on finished needle writer")));
        }
        let attrs_start = 64u64 + self.key.len() as u64;
        let mut pos = attrs_start;
        let mut src = new_attrs;

        // Portion inside sector 0 (kept in RAM until `finish()` writes sector 0 last).
        if pos < SECTOR_SIZE as u64 {
            let n = ((SECTOR_SIZE as u64 - pos) as usize).min(src.len());
            self.first[pos as usize..pos as usize + n].copy_from_slice(&src[..n]);
            src = &src[n..];
            pos += n as u64;
        }
        if src.is_empty() {
            return Ok(());
        }

        // Portion spilled beyond sector 0 into already-flushed disk sectors (< chunk_start).
        if pos < self.chunk_start {
            let flushed_bytes = ((self.chunk_start - pos) as usize).min(src.len());
            let disk_rel_start = pos - (pos % SECTOR_SIZE as u64);
            let disk_rel_end = (pos + flushed_bytes as u64).div_ceil(SECTOR_SIZE as u64) * SECTOR_SIZE as u64;
            let span = (disk_rel_end - disk_rel_start) as usize;
            let mut aligned = AlignedBuffer::new(span);
            self.vm.file.read_at(self.offset + disk_rel_start, &mut aligned[..span])?;
            let in_buf = (pos - disk_rel_start) as usize;
            aligned[in_buf..in_buf + flushed_bytes].copy_from_slice(&src[..flushed_bytes]);
            self.vm.file.write_aligned_at(self.offset + disk_rel_start, &aligned[..span])?;
            self.vm.work.disk_write(span as u64);
            src = &src[flushed_bytes..];
            pos += flushed_bytes as u64;
        }

        // Remainder still buffered inside `self.chunk`.
        if !src.is_empty() {
            let in_chunk = (pos - self.chunk_start) as usize;
            if in_chunk + src.len() > self.chunk_fill {
                return Err(VolumeError::CorruptIndex);
            }
            self.chunk[in_chunk..in_chunk + src.len()].copy_from_slice(src);
        }
        Ok(())
    }

    /// Where the needle starts inside its volume: reserved when the writer was made.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    /// Running Castagnoli CRC32C of the payload bytes written so far.
    pub fn crc(&self) -> u32 {
        self.crc
    }

    /// Sector-aligned total byte length reserved for this needle.
    pub fn total_len(&self) -> u64 {
        self.total_len
    }

    pub fn write(&mut self, data: &[u8]) -> Result<(), VolumeError> {
        self.state = match crate::fsm::needle_step(self.state, crate::fsm::NeedleEvent::Write(data.len() as u64)) {
            Ok(next) => next,
            Err(r) => {
                // A refused write ends the needle: nothing after it may commit.
                self.state = crate::fsm::NeedleState::Failed;
                return Err(refused(r, r.why));
            }
        };
        self.crc = crc32c::crc32c_append(self.crc, data);
        let pos = self.data_start + self.written;
        self.written += data.len() as u64;
        self.place(pos, data)
    }

    /// Puts `data` at `pos` of the needle image: sector 0 is kept for the end, later bytes
    /// go through the chunk buffer, which must have reached `pos`.
    fn place(&mut self, mut pos: u64, mut data: &[u8]) -> Result<(), VolumeError> {
        // Bytes that land in sector 0.
        if pos < SECTOR_SIZE as u64 {
            let n = ((SECTOR_SIZE as u64 - pos) as usize).min(data.len());
            self.first[pos as usize..pos as usize + n].copy_from_slice(&data[..n]);
            data = &data[n..];
            pos += n as u64;
        }
        while !data.is_empty() {
            debug_assert_eq!(pos, self.chunk_start + self.chunk_fill as u64);
            let n = (STREAM_CHUNK - self.chunk_fill).min(data.len());
            self.chunk[self.chunk_fill..self.chunk_fill + n].copy_from_slice(&data[..n]);
            self.chunk_fill += n;
            data = &data[n..];
            pos += n as u64;
            if self.chunk_fill == STREAM_CHUNK {
                if let Err(e) = self.flush_chunk() {
                    self.state = crate::fsm::NeedleState::Failed;
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    fn flush_chunk(&mut self) -> Result<(), VolumeError> {
        let end = (self.chunk_start + self.chunk_fill as u64).div_ceil(SECTOR_SIZE as u64) * SECTOR_SIZE as u64;
        let len = (end - self.chunk_start) as usize;
        if len == 0 {
            return Ok(());
        }
        self.chunk[self.chunk_fill..len].fill(0);
        self.vm.file.write_aligned_at(self.offset + self.chunk_start, &self.chunk[..len])?;
        self.vm.work.disk_write(len as u64);
        self.chunk_start += len as u64;
        self.chunk_fill = 0;
        Ok(())
    }

    /// Writes what is left and then the header; the needle is complete and journaled.
    pub fn finish(mut self, etag_hi: u64, etag_lo: u64) -> Result<NeedleLocation, VolumeError> {
        // Checked before the header is written; the header itself is the move to Committed.
        crate::fsm::needle_step(self.state, crate::fsm::NeedleEvent::Finish).map_err(|r| {
            if r == crate::fsm::BODY_TOO_SHORT {
                VolumeError::Io(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, r.why))
            } else {
                refused(r, r.why)
            }
        })?;
        self.flush_chunk()?;
        let now = self.created_at.unwrap_or_else(|| self.vm.clock.now_ns());
        let key_bytes = self.key.as_bytes();
        let mut header = NeedleHeader {
            magic: NEEDLE_MAGIC,
            header_crc32c: 0,
            payload_crc32c: self.crc,
            flags: self.flags,
            bucket_id: self.bucket_id,
            key_len: key_bytes.len() as u16,
            attrs_len: self.attrs_len,
            key_hash: xxh3_64(key_bytes),
            payload_size: self.payload_size,
            created_at_ns: now,
            etag_hi,
            etag_lo,
            reserved2: 0,
        };
        let mut hdr_bytes = [0u8; 64];
        header.encode(&mut hdr_bytes);
        header.header_crc32c = crc32c::crc32c(&hdr_bytes[8..64]);
        header.encode(&mut hdr_bytes);
        self.first[0..64].copy_from_slice(&hdr_bytes);
        self.first[64..64 + key_bytes.len()].copy_from_slice(key_bytes);
        self.vm.file.write_aligned_at(self.offset, &self.first)?;
        self.vm.work.disk_write(SECTOR_SIZE as u64);
        self.vm.work.payload_copy(self.payload_size);
        let journaled = self.vm.append_index(header.key_hash, self.offset, self.total_len, self.payload_size, self.flags, self.crc);
        // The header is on disk: the record is whole, journaled or not, so it is no gap.
        self.vm.gaps.lock().remove(&self.offset);
        self.vm.committed_end.fetch_max(self.offset + self.total_len, Ordering::SeqCst);
        let seq = self.vm.written_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let loc = NeedleLocation {
            volume_id: self.vm.volume_id,
            offset: self.offset,
            total_len: self.total_len,
            payload_size: self.payload_size,
            payload_crc32c: self.crc,
            seq,
        };
        match journaled {
            Ok(()) => Ok(loc),
            Err(e) => Err(VolumeError::AfterRecord { loc, flags: self.flags, cause: format!("{:?}", e) }),
        }
    }
}

/// When an acknowledged write reaches stable storage (#29, owner decision 2026-11-12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Durability {
    /// The default. Writers wait for a shared sync: one sync of the volume and one of the
    /// journal cover every write that finished while the previous sync ran.
    Group,
    /// Acknowledge after the write; `flush_if_dirty` (a background thread, once a second)
    /// syncs later. A power cut loses about the last second.
    Fast,
    /// Sync after each write before answering.
    Strict,
}

impl Durability {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "group" => Some(Durability::Group),
            "fast" => Some(Durability::Fast),
            "strict" => Some(Durability::Strict),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Durability::Group => "group",
            Durability::Fast => "fast",
            Durability::Strict => "strict",
        }
    }

    pub(crate) fn code(self) -> u8 {
        match self {
            Durability::Group => 0,
            Durability::Fast => 1,
            Durability::Strict => 2,
        }
    }

    pub(crate) fn from_code(c: u8) -> Self {
        match c {
            1 => Durability::Fast,
            2 => Durability::Strict,
            _ => Durability::Group,
        }
    }
}

use crate::fsm::{group_commit_step, waiter_step, PollOutcome, SyncAction, SyncEvent, SyncState, WaiterEvent, WaiterSet};

/// Why `sync_files_once` failed: `fsync` when a sync of the volume or the journal failed
/// (which poisons the volume, #542), not when a pending journal record could not be written.
struct SyncFailure {
    error: VolumeError,
    fsync: bool,
}

/// A needle found by `scan_needles`.
#[derive(Debug, Clone)]
pub struct ScannedNeedle {
    pub bucket_id: u16,
    pub key: String,
    /// Local offset in the volume.
    pub offset: u64,
    pub payload_size: u64,
    pub attrs_len: u16,
    pub total_len: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub flags: u16,
    pub payload_crc32c: u32,
    pub created_at_ns: u64,
    /// Verified payload bytes for `FLAG_ATTR_UPDATE` needles, read directly from the
    /// streaming scan window without faulting the volume memory map at boot (#203).
    pub attr_update_payload: Option<Vec<u8>>,
    /// Plaintext byte size read from `TAG_SSE` (`0x0050`) when the needle is encrypted (#121).
    pub sse_plaintext_size: Option<u64>,
    /// Decoded 64-byte header from the needle sector (#524).
    pub header: NeedleHeader,
}

/// 64-byte Header of a Needle on disk.
#[derive(Debug, Clone)]
pub struct NeedleHeader {
    pub magic: u32,
    pub header_crc32c: u32,
    pub payload_crc32c: u32,
    pub flags: u16,
    pub bucket_id: u16,
    pub key_len: u16,
    /// Length of the attributes block between the key and the payload (format 3, #150).
    /// 0 for none: such a needle is byte for byte a format 2 needle.
    pub attrs_len: u16,
    pub key_hash: u64,
    pub payload_size: u64,
    pub created_at_ns: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub reserved2: u32,
}

impl NeedleHeader {
    /// Where the attributes block starts, from the needle's start.
    pub fn attrs_start(&self) -> usize {
        64 + self.key_len as usize
    }

    /// Where the payload starts, from the needle's start.
    pub fn payload_start(&self) -> usize {
        64 + self.key_len as usize + self.attrs_len as usize
    }

    /// The needle's length on disk, padded to a sector, or `None` on overflow.
    pub fn checked_total_len(&self) -> Option<u64> {
        let raw = (self.payload_start() as u64).checked_add(self.payload_size)?;
        let sector = SECTOR_SIZE as u64;
        let sectors = raw.checked_add(sector - 1)? / sector;
        sectors.checked_mul(sector)
    }

    /// The needle's length on disk, padded to a sector.
    pub fn total_len(&self) -> u64 {
        self.checked_total_len().expect("needle total_len overflow")
    }

    pub fn encode(&self, buf: &mut [u8; 64]) {
        buf[0..4].copy_from_slice(&self.magic.to_le_bytes());
        buf[4..8].copy_from_slice(&self.header_crc32c.to_le_bytes());
        buf[8..12].copy_from_slice(&self.payload_crc32c.to_le_bytes());
        buf[12..14].copy_from_slice(&self.flags.to_le_bytes());
        buf[14..16].copy_from_slice(&self.bucket_id.to_le_bytes());
        buf[16..18].copy_from_slice(&self.key_len.to_le_bytes());
        buf[18..20].copy_from_slice(&self.attrs_len.to_le_bytes());
        buf[20..28].copy_from_slice(&self.key_hash.to_le_bytes());
        buf[28..36].copy_from_slice(&self.payload_size.to_le_bytes());
        buf[36..44].copy_from_slice(&self.created_at_ns.to_le_bytes());
        buf[44..52].copy_from_slice(&self.etag_hi.to_le_bytes());
        buf[52..60].copy_from_slice(&self.etag_lo.to_le_bytes());
        buf[60..64].copy_from_slice(&self.reserved2.to_le_bytes());
    }

    pub fn decode(buf: &[u8; 64]) -> Result<Self, VolumeError> {
        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        if magic != NEEDLE_MAGIC {
            return Err(VolumeError::InvalidMagic {
                expected: NEEDLE_MAGIC,
                actual: magic,
            });
        }

        let header_crc32c = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let computed_header_crc = crc32c::crc32c(&buf[8..64]);
        if header_crc32c != computed_header_crc {
            return Err(VolumeError::HeaderCrcMismatch {
                expected: header_crc32c,
                actual: computed_header_crc,
            });
        }

        Ok(Self {
            magic,
            header_crc32c,
            payload_crc32c: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            flags: u16::from_le_bytes(buf[12..14].try_into().unwrap()),
            bucket_id: u16::from_le_bytes(buf[14..16].try_into().unwrap()),
            key_len: u16::from_le_bytes(buf[16..18].try_into().unwrap()),
            attrs_len: u16::from_le_bytes(buf[18..20].try_into().unwrap()),
            key_hash: u64::from_le_bytes(buf[20..28].try_into().unwrap()),
            payload_size: u64::from_le_bytes(buf[28..36].try_into().unwrap()),
            created_at_ns: u64::from_le_bytes(buf[36..44].try_into().unwrap()),
            etag_hi: u64::from_le_bytes(buf[44..52].try_into().unwrap()),
            etag_lo: u64::from_le_bytes(buf[52..60].try_into().unwrap()),
            reserved2: u32::from_le_bytes(buf[60..64].try_into().unwrap()),
        })
    }
}

pub struct MmapOwner(pub Arc<Mmap>);

impl AsRef<[u8]> for MmapOwner {
    fn as_ref(&self) -> &[u8] {
        &self.0[..]
    }
}

/// Bytes per `.idx` journal record (key hash, volume id, offset, total length, payload size,
/// flags, payload CRC).
const IDX_RECORD: usize = 42;
/// Streaming buffer size for `.idx` journal scans (~688 KiB, an exact multiple of `IDX_RECORD`).
const IDX_SCAN_CHUNK: usize = IDX_RECORD * 16_384;

/// `--verify-payloads-at-boot` (#412): the open checks every payload's CRC, journaled or not.
/// For the first start after upgrading from a build before #412, whose journals may record
/// needles that were never synced, and after suspected disk trouble.
static VERIFY_PAYLOADS_AT_BOOT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Makes every later open check every payload's CRC (`--verify-payloads-at-boot`).
pub fn set_verify_payloads_at_boot(on: bool) {
    VERIFY_PAYLOADS_AT_BOOT.store(on, Ordering::SeqCst);
}

/// Offsets the `.idx` journal records, one bit per sector of the volume (#412): 1 MiB for a
/// 32 GiB span. A recorded needle's bytes were synced before its record was written.
struct Journaled(Vec<u64>);

impl Journaled {
    fn new(span: u64) -> Self {
        Journaled(vec![0u64; (span / SECTOR_SIZE as u64).div_ceil(64) as usize])
    }

    fn set(&mut self, offset: u64) {
        let s = offset / SECTOR_SIZE as u64;
        if let Some(w) = self.0.get_mut((s / 64) as usize) {
            *w |= 1 << (s % 64);
        }
    }

    fn has(&self, offset: u64) -> bool {
        let s = offset / SECTOR_SIZE as u64;
        offset.is_multiple_of(SECTOR_SIZE as u64) && self.0.get((s / 64) as usize).is_some_and(|w| w & (1 << (s % 64)) != 0)
    }
}

/// Streams the `.idx` journal in `IDX_SCAN_CHUNK` pieces, marks every recorded offset in
/// `marks`, and returns the highest one (`>= SECTOR_SIZE`), or `None` when it has none.
fn scan_journal<F: VolFile>(journal: &F, journal_len: u64, marks: &mut Journaled) -> Result<Option<u64>, VolumeError> {
    let valid_len = journal_len - (journal_len % IDX_RECORD as u64);
    if valid_len == 0 {
        return Ok(None);
    }
    let mut buf = vec![0u8; IDX_SCAN_CHUNK.min(valid_len as usize)];
    let mut pos = 0u64;
    let mut max_off: Option<u64> = None;
    while pos < valid_len {
        let n = buf.len().min((valid_len - pos) as usize);
        journal.read_at(pos, &mut buf[..n])?;
        for r in buf[..n].as_chunks::<IDX_RECORD>().0 {
            let o = u64::from_le_bytes(r[12..20].try_into().unwrap());
            if o >= SECTOR_SIZE as u64 {
                max_off = Some(max_off.map_or(o, |m| m.max(o)));
                marks.set(o);
            }
        }
        pos += n as u64;
    }
    Ok(max_off)
}

/// Streams the `.idx` journal in `IDX_SCAN_CHUNK` pieces and returns the `total_len` of the
/// record at `target_offset`, if present.
fn scan_journal_total_len<F: VolFile>(journal: &F, journal_len: u64, target_offset: u64) -> Result<Option<u64>, VolumeError> {
    let valid_len = journal_len - (journal_len % IDX_RECORD as u64);
    if valid_len == 0 {
        return Ok(None);
    }
    let mut buf = vec![0u8; IDX_SCAN_CHUNK.min(valid_len as usize)];
    let mut pos = 0u64;
    while pos < valid_len {
        let n = buf.len().min((valid_len - pos) as usize);
        journal.read_at(pos, &mut buf[..n])?;
        for r in buf[..n].as_chunks::<IDX_RECORD>().0 {
            let o = u64::from_le_bytes(r[12..20].try_into().unwrap());
            if o == target_offset {
                return Ok(Some(u64::from_le_bytes(r[20..28].try_into().unwrap())));
            }
        }
        pos += n as u64;
    }
    Ok(None)
}

/// Outcome of scrubbing one needle in a volume (#155).
#[derive(Debug, Clone)]
pub enum ScrubNeedleResult {
    Good {
        offset: u64,
        key: String,
        payload_size: u64,
    },
    Bad {
        offset: u64,
        key: String,
        payload_size: u64,
        error: String,
    },
}

fn pace_scrub(spent: u64, started: std::time::Instant, rate_bytes_per_sec: u64, stop: &std::sync::atomic::AtomicBool) {
    if rate_bytes_per_sec == 0 {
        return;
    }
    let mut rem = crate::throttle::delay_for(spent, started.elapsed(), rate_bytes_per_sec);
    while !rem.is_zero() && !stop.load(Ordering::Relaxed) {
        let slice = rem.min(std::time::Duration::from_millis(50));
        std::thread::sleep(slice);
        rem = crate::throttle::delay_for(spent, started.elapsed(), rate_bytes_per_sec);
    }
}

/// Streams the `.idx` journal in `IDX_SCAN_CHUNK` pieces and returns the smallest indexed needle
/// offset strictly greater than `after` (`>= SECTOR_SIZE`), so recovery can jump over a gap
/// without retaining every offset in memory.
fn next_indexed_in_journal<F: VolFile>(journal: &F, journal_len: u64, after: u64) -> Result<Option<u64>, VolumeError> {
    let valid_len = journal_len - (journal_len % IDX_RECORD as u64);
    if valid_len == 0 {
        return Ok(None);
    }
    let mut buf = vec![0u8; IDX_SCAN_CHUNK.min(valid_len as usize)];
    let mut pos = 0u64;
    let mut best: Option<u64> = None;
    while pos < valid_len {
        let n = buf.len().min((valid_len - pos) as usize);
        journal.read_at(pos, &mut buf[..n])?;
        for r in buf[..n].as_chunks::<IDX_RECORD>().0 {
            let o = u64::from_le_bytes(r[12..20].try_into().unwrap());
            if o >= SECTOR_SIZE as u64 && o > after {
                best = Some(best.map_or(o, |b| b.min(o)));
            }
        }
        pos += n as u64;
    }
    Ok(best)
}

/// Appends, in order, the pending journal records numbered below `limit`. A write that fails
/// is cut back off the file, so a partly written record never shifts the records after it,
/// and it and the ones after it stay pending.
fn write_pending<F: VolFile>(journal: &F, end: &mut u64, pending: &mut Vec<(u64, [u8; IDX_RECORD])>, limit: u64) -> Result<(), VolumeError> {
    let mut written = 0;
    let mut result = Ok(());
    for (n, rec) in pending.iter() {
        if *n >= limit {
            break;
        }
        let start = *end;
        if let Err(e) = journal.write_at(start, rec) {
            let _ = journal.set_len(start);
            result = Err(VolumeError::Io(e));
            break;
        }
        *end = start + IDX_RECORD as u64;
        written += 1;
    }
    pending.drain(..written);
    result
}

/// Checks a needle found at open: its length, key hash and attributes, and, when `payload` is
/// true, its payload CRC. Adds the payload bytes it hashed to `verified`.
fn verify_needle_integrity<F: VolFile>(
    window: &mut AlignedScanWindow<'_, F>,
    offset: u64,
    hdr: &NeedleHeader,
    payload: bool,
    verified: &mut u64,
) -> Result<bool, VolumeError> {
    let key_end = 64usize + hdr.key_len as usize;
    let attrs_len = hdr.attrs_len as usize;
    let p_start = key_end + attrs_len;
    let Some(p_end) = (p_start as u64).checked_add(hdr.payload_size) else {
        return Ok(false);
    };
    let Some(total_len) = hdr.checked_total_len() else {
        return Ok(false);
    };
    if p_end > total_len {
        return Ok(false);
    }
    let meta_sectors = p_start.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
    // A journaled needle was synced before its record was written: only its metadata is read.
    let read_to = if payload { total_len } else { (meta_sectors as u64).max(SECTOR_SIZE as u64).min(total_len) };
    let mut crc = 0u32;
    let mut pos = 0u64;
    while pos < read_to {
        let remain = ((read_to - pos) as usize).min(SCAN_BATCH_BYTES);
        let Some(chunk) = window.read_at(offset + pos, remain)? else {
            return Ok(false);
        };
        if pos == 0 {
            if remain < meta_sectors {
                return Ok(false);
            }
            if xxh3_64(&chunk[64..key_end]) != hdr.key_hash {
                return Ok(false);
            }
            if attrs_len > 0 && crate::attrs::Attrs::decode(&chunk[key_end..p_start]).is_err() {
                return Ok(false);
            }
        }
        if payload {
            let lo = (p_start as u64).max(pos);
            let hi = p_end.min(pos + remain as u64);
            if lo < hi {
                crc = crc32c::crc32c_append(crc, &chunk[(lo - pos) as usize..(hi - pos) as usize]);
                *verified += hi - lo;
            }
        }
        pos += remain as u64;
    }
    Ok(!payload || crc == hdr.payload_crc32c)
}
/// One write counted in `VolumeManager::writers_in_flight` (#167).
struct InFlight<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<Fs: VolFs> Drop for NeedleWriter<Fs> {
    /// The streamed write has ended: finished (its header is written) or abandoned.
    fn drop(&mut self) {
        self.vm.writers_in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Needle buffers kept for the next write (#454). A fresh zeroed buffer per write cost a page
/// fault for every 4 KiB of payload: about 14% of the server's CPU at PUT 1 MiB. Buffers are
/// sized in steps of `WRITE_POOL_STEP` so writes of nearly the same size share them; at most
/// `WRITE_POOL_BYTES` are kept, and none larger than `WRITE_POOL_MAX_BUFFER`.
const WRITE_POOL_STEP: usize = 64 * 1024;
const WRITE_POOL_BYTES: usize = 8 * 1024 * 1024;
const WRITE_POOL_MAX_BUFFER: usize = 4 * 1024 * 1024 + 2 * WRITE_POOL_STEP;

#[derive(Default)]
struct WritePool {
    bufs: std::collections::VecDeque<AlignedBuffer>,
    bytes: usize,
    /// Set once a volume is no longer active (#527); buffers returned afterwards are dropped.
    retired: bool,
}

/// A buffer from `WritePool`, given back when dropped.
struct PooledBuffer<'a> {
    pool: &'a Mutex<WritePool>,
    buf: Option<AlignedBuffer>,
}

impl std::ops::Deref for PooledBuffer<'_> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.buf.as_deref().expect("buffer present until drop")
    }
}

impl std::ops::DerefMut for PooledBuffer<'_> {
    fn deref_mut(&mut self) -> &mut [u8] {
        self.buf.as_deref_mut().expect("buffer present until drop")
    }
}

impl Drop for PooledBuffer<'_> {
    fn drop(&mut self) {
        let Some(buf) = self.buf.take() else { return };
        if buf.len() > WRITE_POOL_MAX_BUFFER {
            return;
        }
        let mut pool = self.pool.lock();
        if pool.retired {
            return;
        }
        while pool.bytes + buf.len() > WRITE_POOL_BYTES {
            match pool.bufs.pop_front() {
                Some(old) => pool.bytes -= old.len(),
                None => return,
            }
        }
        pool.bytes += buf.len();
        pool.bufs.push_back(buf);
    }
}

pub struct VolumeManager<Fs: VolFs = DiskFs> {
    dir: PathBuf,
    volume_id: u32,
    file: Arc<Fs::File>,
    /// The `.idx` journal, and where the next record goes.
    journal: Arc<Fs::File>,
    journal_end: Mutex<u64>,
    current_offset: AtomicU64,
    mmap: RwLock<Option<Arc<Mmap>>>,
    remap_count: AtomicU64,
    is_sparse: bool,
    /// The file's length as this process set it: a growing volume is extended in steps of
    /// `growth_step` ahead of its writes, so the read mapping, which covers the whole file,
    /// is redone once per step and not once per new read (#178). The written end is
    /// `current_offset`; what lies between is zeros, which recovery stops at and the next
    /// open truncates. A sparse volume is mapped once at its full span and never grows.
    allocated: AtomicU64,
    growth_step: AtomicU64,
    grow_lock: parking_lot::Mutex<()>,
    max_span: AtomicU64,
    work: Arc<WorkCounters>,
    clock: Arc<dyn Clock>,
    fail_next_write: std::sync::atomic::AtomicBool,
    /// Tests: the next journal append fails, after the needle is on disk (#184).
    fail_next_index: std::sync::atomic::AtomicBool,
    fail_next_sync: std::sync::atomic::AtomicBool,
    /// Whether `VolFile::clone_range_from` (`ioctl(FICLONERANGE)`) may still work on this volume;
    /// flipped to `false` on permanent `Unsupported`/`EOPNOTSUPP`/`ENOTSUP`/`EXDEV` (#524).
    reflink_supported: AtomicBool,
    /// Journal records not yet written, numbered in the order their needles were written. A
    /// record is written only by a sync, after the volume sync that covers its needle (#412),
    /// so every record on disk names a needle whose bytes are on disk.
    pending_journal: Mutex<Vec<(u64, [u8; IDX_RECORD])>>,
    /// Records numbered so far; changed only under `pending_journal`'s lock.
    journal_pushed: AtomicU64,
    /// Payload bytes whose CRC the open checked (#412).
    payload_verified_at_open: u64,
    /// Writes that have reserved an offset here and not yet written their header (#167). A
    /// streamed PUT counts from `begin_needle` until its `NeedleWriter` is dropped.
    writers_in_flight: std::sync::atomic::AtomicUsize,
    /// Needle buffers for `write_needle_with_attrs` (#454); emptied by `seal`.
    write_pool: Mutex<WritePool>,
    /// Needle buffers allocated, not taken from `write_pool` (#454).
    needle_buffer_allocs: AtomicU64,
    /// `fsm::VolumePhase` as its code: active, full, sealed, compacting or removed (#539).
    /// Changed only through `volume_event`; read without a lock by every write.
    phase: std::sync::atomic::AtomicU8,
    /// Reservations made in this process that may never get a header: a streamed needle from
    /// `begin_needle` until `finish` indexes it, and a `write_needle_at` that failed after it
    /// reserved. `scan_needles` steps over them; `indexed` covers only what the journal held
    /// at open, so without this a scan stopped at such a gap and compaction did not list the
    /// needles after it (#167). Offset to length; one entry per streamed PUT in flight.
    gaps: parking_lot::Mutex<std::collections::BTreeMap<u64, u64>>,
    /// Gaps discovered at open time (`gap_offset -> gap_len`) from the `.idx` journal.
    open_gaps: BTreeMap<u64, u64>,
    /// Highest offset in the `.idx` journal at open time, and the journal byte length then.
    max_indexed_at_open: Option<u64>,
    journal_len_at_open: u64,
    /// Format version in the superblock: what the needles of this volume may use (FORMAT.md).
    format: u32,
    /// Superblock creation timestamp (ns since Unix epoch), used by pool compaction to decide
    /// whether another volume may hold needles older than an unversioned tombstone (#862).
    created_at_ns: u64,
    durability: std::sync::atomic::AtomicU8,
    flusher_started: AtomicBool,
    /// Sequence number of the last write whose needle and journal record are written.
    written_seq: AtomicU64,
    /// Highest byte offset of a needle whose header+payload landed in the volume (excluding
    /// unwritten trailing reservations from VolumeFull/ensure_allocated/write faults).
    committed_end: AtomicU64,
    sync_state: Mutex<SyncInner>,
    sync_done: Condvar,
}

/// Streaming, CRC32C-verifying reader over a committed needle payload (#862).
/// Reads sequentially via positioned disk I/O (`read_cached`) without mapping the volume or
/// materializing the full object in heap RAM.
pub struct NeedlePayloadReader<'a, Fs: VolFs = DiskFs> {
    vm: &'a VolumeManager<Fs>,
    payload_at: u64,
    payload_size: u64,
    pos: u64,
    expected_crc: u32,
    running_crc: u32,
    verified: bool,
}

impl<Fs: VolFs> std::io::Read for NeedlePayloadReader<'_, Fs> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.payload_size {
            if !self.verified {
                self.verified = true;
                if self.running_crc != self.expected_crc {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "needle payload CRC32C mismatch: expected {:08x}, actual {:08x}",
                            self.expected_crc, self.running_crc
                        ),
                    ));
                }
            }
            return Ok(0);
        }
        let remaining = (self.payload_size - self.pos) as usize;
        let to_read = buf.len().min(remaining);
        if to_read == 0 {
            return Ok(0);
        }
        self.vm
            .read_cached(self.payload_at + self.pos, &mut buf[..to_read])
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        self.running_crc = crc32c::crc32c_append(self.running_crc, &buf[..to_read]);
        self.vm.work.payload_verify(to_read as u64);
        self.pos += to_read as u64;
        if self.pos == self.payload_size && !self.verified {
            self.verified = true;
            if self.running_crc != self.expected_crc {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "needle payload CRC32C mismatch: expected {:08x}, actual {:08x}",
                        self.expected_crc, self.running_crc
                    ),
                ));
            }
        }
        Ok(to_read)
    }
}

#[derive(Default)]
struct SyncInner {
    state: SyncState,
    blocking_waiters: usize,
    next_waiter_id: u64,
    /// Who waits and who is elected: decided by `fsm::waiter_step` (#601).
    waiters: WaiterSet,
    /// The waker of each waiting or elected writer, by id.
    wakers: std::collections::HashMap<u64, Waker>,
}

impl SyncInner {
    /// Carries out `fsm::waiter_step` for `event`; returns the wakers to wake once the lock is
    /// released.
    fn waiter_event(&mut self, event: WaiterEvent) -> Vec<Waker> {
        let plan = waiter_step(&self.waiters, event);
        self.waiters = plan.waiters;
        plan.wake.iter().filter_map(|id| self.wakers.remove(id)).collect()
    }
}

struct SyncerGuard<'a, Fs: VolFs>(&'a VolumeManager<Fs>);

impl<Fs: VolFs> Drop for SyncerGuard<'_, Fs> {
    fn drop(&mut self) {
        self.0.sync_event(SyncEvent::SyncerFinished);
    }
}

struct OwnedSyncerGuard<Fs: VolFs>(Arc<VolumeManager<Fs>>);

impl<Fs: VolFs> Drop for OwnedSyncerGuard<Fs> {
    fn drop(&mut self) {
        self.0.sync_event(SyncEvent::SyncerFinished);
    }
}

enum GroupWaitResult {
    Durable,
    Failed,
    StartSync,
}

struct DurableWait<'a, Fs: VolFs> {
    vm: &'a VolumeManager<Fs>,
    seq: u64,
    id: u64,
    active: bool,
}

impl<'a, Fs: VolFs> DurableWait<'a, Fs> {
    fn new(vm: &'a VolumeManager<Fs>, seq: u64) -> Self {
        Self { vm, seq, id: 0, active: false }
    }
}

impl<Fs: VolFs> Future for DurableWait<'_, Fs> {
    type Output = GroupWaitResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (out, to_wake) = {
            let mut inner = self.vm.sync_state.lock();
            let (next, action) = group_commit_step(inner.state, SyncEvent::Request { seq: self.seq });
            inner.state = next;
            let outcome = match action {
                SyncAction::Durable => PollOutcome::Durable,
                SyncAction::Failed => PollOutcome::Failed,
                SyncAction::StartSync => PollOutcome::StartSync,
                SyncAction::Wait => PollOutcome::Wait,
                SyncAction::WakeWaiters | SyncAction::Poison | SyncAction::None => {
                    unreachable!("Request gives {:?}", action)
                }
            };
            if outcome == PollOutcome::Wait && self.id == 0 {
                inner.next_waiter_id += 1;
                self.id = inner.next_waiter_id;
            }
            let (syncing, poisoned) = (inner.state.syncing, inner.state.poisoned);
            let to_wake = inner.waiter_event(WaiterEvent::Polled { id: self.id, seq: self.seq, outcome, syncing, poisoned });
            let out = match outcome {
                PollOutcome::Wait => {
                    self.active = true;
                    match inner.wakers.get_mut(&self.id) {
                        Some(w) if w.will_wake(cx.waker()) => {}
                        Some(w) => w.clone_from(cx.waker()),
                        None => {
                            inner.wakers.insert(self.id, cx.waker().clone());
                        }
                    }
                    Poll::Pending
                }
                done => {
                    if self.active {
                        inner.wakers.remove(&self.id);
                        self.active = false;
                    }
                    Poll::Ready(match done {
                        PollOutcome::Durable => GroupWaitResult::Durable,
                        PollOutcome::Failed => GroupWaitResult::Failed,
                        _ => GroupWaitResult::StartSync,
                    })
                }
            };
            (out, to_wake)
        };
        for waker in to_wake {
            waker.wake();
        }
        out
    }
}

impl<Fs: VolFs> Drop for DurableWait<'_, Fs> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let to_wake = {
            let mut inner = self.vm.sync_state.lock();
            inner.wakers.remove(&self.id);
            let (syncing, poisoned) = (inner.state.syncing, inner.state.poisoned);
            inner.waiter_event(WaiterEvent::Cancelled { id: self.id, syncing, poisoned })
        };
        for waker in to_wake {
            waker.wake();
        }
    }
}

impl VolumeManager<DiskFs> {
    pub fn open(dir: &Path, volume_id: u32) -> Result<Self, VolumeError> {
        let sparse = std::env::var("AWAN_SPARSE_VOLUME").ok().as_deref() == Some("1");
        Self::open_mode(dir, volume_id, sparse)
    }

    pub fn open_sparse(dir: &Path, volume_id: u32) -> Result<Self, VolumeError> {
        Self::open_mode(dir, volume_id, true)
    }

    pub fn open_mode(dir: &Path, volume_id: u32, sparse: bool) -> Result<Self, VolumeError> {
        Self::open_mode_with_clock(dir, volume_id, sparse, Arc::new(SystemClock))
    }

    pub fn open_mode_with_clock(dir: &Path, volume_id: u32, sparse: bool, clock: Arc<dyn Clock>) -> Result<Self, VolumeError> {
        Self::open_with(&DiskFs, dir, volume_id, sparse, clock)
    }
}

impl<Fs: VolFs> VolumeManager<Fs> {
    /// Opens a volume whose files live in `fs`: the disk in production, the simulation's
    /// files in tests (#213, decision 67).
    pub fn open_with(fs: &Fs, dir: &Path, volume_id: u32, mut sparse: bool, clock: Arc<dyn Clock>) -> Result<Self, VolumeError> {
        if volume_id == 0 || volume_id > MAX_VOLUME_ID {
            return Err(VolumeError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("volume_id {} exceeds valid range 1..={}", volume_id, MAX_VOLUME_ID),
            )));
        }
        let dat_path = dir.join(format!("volume_{:04}.dat", volume_id));
        let idx_path = dir.join(format!("volume_{:04}.idx", volume_id));

        let file_exists = fs.exists(&dat_path);
        let aligned_file = fs.open(&dat_path, FileKind::Data, true)?;

        let journal = fs.open(&idx_path, FileKind::Journal, true)?;
        // Truncate any torn trailing bytes so subsequent appends stay IDX_RECORD-aligned.
        let raw_journal_len = journal.len()?;
        let journal_len = (raw_journal_len / IDX_RECORD as u64) * IDX_RECORD as u64;
        if raw_journal_len != journal_len {
            journal.set_len(journal_len)?;
            journal.sync_all()?;
        }
        let mut open_gaps: BTreeMap<u64, u64> = BTreeMap::new();

        let mut file_len = aligned_file.len()?;
        let mut journaled = Journaled::new(file_len.max(MAX_VOLUME_SPAN));
        let max_indexed = scan_journal(&*journal, journal_len, &mut journaled)?;
        let mut payload_verified_at_open = 0u64;
        if file_len >= MAX_VOLUME_SPAN {
            sparse = true;
        }

        if !file_exists {
            // Write 4096B Superblock
            let mut super_buf = AlignedBuffer::new(SECTOR_SIZE);
            super_buf[0..4].copy_from_slice(&SUPERBLOCK_MAGIC.to_le_bytes());
            super_buf[4..8].copy_from_slice(&volume_id.to_le_bytes());
            let now = clock.now_ns();
            super_buf[8..16].copy_from_slice(&now.to_le_bytes());
            let crc = crc32c::crc32c(&super_buf[0..16]);
            super_buf[16..20].copy_from_slice(&crc.to_le_bytes());
            super_buf[20..24].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
            aligned_file.write_aligned_at(0, &super_buf)?;

            if sparse {
                let _ = aligned_file.make_sparse();
                aligned_file.set_len(MAX_VOLUME_SPAN)?;
                file_len = MAX_VOLUME_SPAN;
            } else {
                file_len = SECTOR_SIZE as u64;
            }
            fs.sync_dir(dir)?;
        } else if sparse && file_len < MAX_VOLUME_SPAN {
            let _ = aligned_file.make_sparse();
            aligned_file.set_len(MAX_VOLUME_SPAN)?;
            file_len = MAX_VOLUME_SPAN;
        }

        // Run Crash Recovery Scan
        let mut scan_offset = SECTOR_SIZE as u64;
        let mut format = FORMAT_VERSION;
        let created_at_ns;

        let mut need_superblock_rewrite = file_len < SECTOR_SIZE as u64;
        let mut super_buf = AlignedBuffer::new(SECTOR_SIZE);
        if !need_superblock_rewrite {
            aligned_file.read_aligned_at(0, &mut super_buf)?;
            // A brand-new volume that crashed before its first write synced can leave an
            // empty 4096-byte zero-filled inode with no needles and an empty journal.
            if file_len == SECTOR_SIZE as u64
                && journal_len == 0
                && super_buf.iter().all(|&b| b == 0)
            {
                need_superblock_rewrite = true;
            }
        }

        if need_superblock_rewrite {
            // Corrupt/empty superblock on an empty volume: rewrite complete superblock.
            let mut sb = AlignedBuffer::new(SECTOR_SIZE);
            sb[0..4].copy_from_slice(&SUPERBLOCK_MAGIC.to_le_bytes());
            sb[4..8].copy_from_slice(&volume_id.to_le_bytes());
            let now = clock.now_ns();
            created_at_ns = now;
            sb[8..16].copy_from_slice(&now.to_le_bytes());
            let crc = crc32c::crc32c(&sb[0..16]);
            sb[16..20].copy_from_slice(&crc.to_le_bytes());
            sb[20..24].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
            aligned_file.write_aligned_at(0, &sb)?;
            fs.sync_dir(dir)?;
            scan_offset = SECTOR_SIZE as u64;
        } else {
            // Verify Superblock
            let magic = u32::from_le_bytes(super_buf[0..4].try_into().unwrap());
            if magic != SUPERBLOCK_MAGIC {
                return Err(VolumeError::InvalidSuperblock);
            }
            created_at_ns = u64::from_le_bytes(super_buf[8..16].try_into().unwrap());
            let found = superblock_format(&super_buf);
            if found > FORMAT_VERSION {
                return Err(VolumeError::UnsupportedFormat { found, supported: FORMAT_VERSION });
            }
            let stored_vol_id = u32::from_le_bytes(super_buf[4..8].try_into().unwrap());
            if stored_vol_id != volume_id {
                return Err(VolumeError::InvalidSuperblock);
            }
            let stored_crc = u32::from_le_bytes(super_buf[16..20].try_into().unwrap());
            let computed_crc = crc32c::crc32c(&super_buf[0..16]);
            if stored_crc != computed_crc {
                return Err(VolumeError::InvalidSuperblock);
            }
            format = found;

            let jump_in_journal = |at: u64, open_gaps: &mut BTreeMap<u64, u64>| -> Result<Option<u64>, VolumeError> {
                if !max_indexed.is_some_and(|m| at < m) {
                    return Ok(None);
                }
                let next = next_indexed_in_journal(&*journal, journal_len, at)?;
                if let Some(n) = next {
                    open_gaps.insert(at, n - at);
                }
                Ok(next)
            };

            // Scan valid needles
            let mut last_valid_end = SECTOR_SIZE as u64;
            let mut window = AlignedScanWindow::new(&*aligned_file, file_len, None);
            while let Some(sector) = window.read_at(scan_offset, SECTOR_SIZE)? {
                let mut header_bytes = [0u8; 64];
                header_bytes.copy_from_slice(&sector[0..64]);

                let magic = u32::from_le_bytes(header_bytes[0..4].try_into().unwrap());
                let valid_hdr = match (magic == NEEDLE_MAGIC)
                    .then(|| NeedleHeader::decode(&header_bytes).ok())
                    .flatten()
                {
                    Some(hdr)
                        if hdr
                            .checked_total_len()
                            .and_then(|tl| scan_offset.checked_add(tl))
                            .is_some_and(|end| end <= file_len) =>
                    {
                        let payload = VERIFY_PAYLOADS_AT_BOOT.load(Ordering::SeqCst) || !journaled.has(scan_offset);
                        if verify_needle_integrity(&mut window, scan_offset, &hdr, payload, &mut payload_verified_at_open)? {
                            Some(hdr)
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                let Some(hdr) = valid_hdr else {
                    // Unwritten or torn needle: step over it when the journal knows a later needle.
                    match jump_in_journal(scan_offset, &mut open_gaps)? {
                        Some(next) => {
                            scan_offset = next;
                            continue;
                        }
                        None => break,
                    }
                };

                let total_len = hdr.total_len();
                if journaled.has(scan_offset) && !VERIFY_PAYLOADS_AT_BOOT.load(Ordering::SeqCst) && total_len > SCAN_BATCH_BYTES as u64 {
                    window.cap_next_refill(SKIP_REFILL_BYTES);
                }
                last_valid_end = scan_offset + total_len;
                scan_offset += total_len;
            }
            scan_offset = last_valid_end;

            if sparse {
                if file_len > MAX_VOLUME_SPAN {
                    aligned_file.set_len(MAX_VOLUME_SPAN)?;
                    aligned_file.sync_all()?;
                }
            } else if file_len != scan_offset {
                // Truncate torn tail bytes if any
                aligned_file.set_len(scan_offset)?;
                aligned_file.sync_all()?;
            }
        }

        let initial_mmap = if sparse {
            aligned_file.map()?.map(Arc::new)
        } else {
            None
        };

        open_gaps.retain(|&off, _| off < scan_offset);

        let allocated = if sparse { MAX_VOLUME_SPAN } else { aligned_file.len()? };
        Ok(Self {
            dir: dir.to_path_buf(),
            volume_id,
            file: aligned_file,
            journal,
            journal_end: Mutex::new(journal_len),
            durability: std::sync::atomic::AtomicU8::new(Durability::Group.code()),
            flusher_started: AtomicBool::new(false),
            written_seq: AtomicU64::new(0),
            committed_end: AtomicU64::new(scan_offset),
            sync_state: Mutex::new(SyncInner::default()),
            sync_done: Condvar::new(),
            current_offset: AtomicU64::new(scan_offset),
            mmap: RwLock::new(initial_mmap),
            remap_count: AtomicU64::new(0),
            is_sparse: sparse,
            allocated: AtomicU64::new(allocated),
            growth_step: AtomicU64::new(growth_step_from_env()),
            grow_lock: parking_lot::Mutex::new(()),
            max_span: AtomicU64::new(MAX_VOLUME_SPAN),
            work: Arc::new(WorkCounters::default()),
            fail_next_write: std::sync::atomic::AtomicBool::new(false),
            fail_next_index: std::sync::atomic::AtomicBool::new(false),
            fail_next_sync: std::sync::atomic::AtomicBool::new(false),
            reflink_supported: AtomicBool::new(true),
            pending_journal: Mutex::new(Vec::new()),
            journal_pushed: AtomicU64::new(0),
            payload_verified_at_open,
            writers_in_flight: std::sync::atomic::AtomicUsize::new(0),
            write_pool: Mutex::new(WritePool::default()),
            needle_buffer_allocs: AtomicU64::new(0),
            phase: std::sync::atomic::AtomicU8::new(crate::fsm::VolumePhase::Active.code()),
            gaps: parking_lot::Mutex::new(std::collections::BTreeMap::new()),
            open_gaps,
            max_indexed_at_open: max_indexed,
            journal_len_at_open: journal_len,
            format,
            created_at_ns,
            clock,
        })
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The volume's format version (1 or 2). Compressed needles (#51) need 2.
    pub fn format(&self) -> u32 {
        self.format
    }

    /// Superblock creation timestamp (ns since Unix epoch).
    pub fn created_at_ns(&self) -> u64 {
        self.created_at_ns
    }

    /// The first `n` payload bytes of the needle at `local`, from its first sector.
    pub fn payload_prefix(&self, local: u64, key_len: usize, n: usize) -> Result<Vec<u8>, VolumeError> {
        let mut buf = AlignedBuffer::new(SECTOR_SIZE);
        self.work.disk_read();
        self.file.read_aligned_at(local, &mut buf)?;
        let mut hdr_bytes = [0u8; 64];
        hdr_bytes.copy_from_slice(&buf[0..64]);
        let header = NeedleHeader::decode(&hdr_bytes)?;
        let start = header.payload_start();
        if header.key_len as usize != key_len || start + n > SECTOR_SIZE {
            return Err(VolumeError::CorruptIndex);
        }
        Ok(buf[start..start + n].to_vec())
    }

    /// Fault injection for tests: the next `write_needle` reserves its offset and then fails,
    /// as a disk error would, leaving a gap in the volume.
    pub fn fail_next_write(&self) {
        self.fail_next_write.store(true, Ordering::SeqCst);
    }

    /// Tests: makes the next journal append fail after its needle was written, which leaves
    /// a complete record in the volume that the write reports as failed (#184).
    pub fn fail_next_index(&self) {
        self.fail_next_index.store(true, Ordering::SeqCst);
    }

    /// Tests: makes the next sync of the volume fail, as a disk error would, after the needles
    /// it covers were written (#184).
    pub fn fail_next_sync(&self) {
        self.fail_next_sync.store(true, Ordering::SeqCst);
    }

    /// Largest byte offset a needle may reach in this volume (default `MAX_VOLUME_SPAN`).
    /// Smaller spans are for tests and small deployments.
    pub fn set_max_span(&self, span: u64) {
        self.max_span.store(span, Ordering::SeqCst);
    }

    pub fn max_span(&self) -> u64 {
        self.max_span.load(Ordering::SeqCst)
    }

    /// How far ahead of its writes a growing volume's file is extended (#178).
    pub fn set_growth_step(&self, step: u64) {
        self.growth_step.store(step.max(SECTOR_SIZE as u64) / SECTOR_SIZE as u64 * SECTOR_SIZE as u64, Ordering::SeqCst);
    }

    /// The file's length: the written end plus at most one growth step of zeros.
    pub fn allocated_len(&self) -> u64 {
        self.allocated.load(Ordering::SeqCst)
    }

    /// Makes the file at least `end` bytes long (#178). Up to a quarter of the growth step
    /// (64 MiB by default) a volume grows by its writes, as before: remapping a small volume
    /// is cheap, and a small deployment pays no disk for space it has not written. Past that
    /// the file is extended ahead, by a quarter of its length, at least 1 MiB and at most the
    /// step, so the mapping is redone once per extension. Not past the span, and never to
    /// exactly `MAX_VOLUME_SPAN`, which is how a sparse volume is recognised. The extension
    /// is a plain length change, not a sparse file, so a flush costs what it costs for a file
    /// that grows by writing (decision 52).
    fn ensure_allocated(&self, end: u64) -> Result<(), VolumeError> {
        let step = self.growth_step.load(Ordering::SeqCst);
        if self.is_sparse || end <= step / 4 || end <= self.allocated.load(Ordering::SeqCst) {
            return Ok(());
        }
        let _g = self.grow_lock.lock();
        // Below the threshold the file grew by its writes; it is at least that long now.
        let current = self.allocated.load(Ordering::SeqCst).max(step / 4);
        if end <= self.allocated.load(Ordering::SeqCst) {
            return Ok(());
        }
        let grow = (current / 4).clamp(step.min(1 << 20), step);
        let limit = self.max_span().min(MAX_VOLUME_SPAN - SECTOR_SIZE as u64);
        let target = end.max(current + grow).div_ceil(SECTOR_SIZE as u64).saturating_mul(SECTOR_SIZE as u64).min(limit).max(end);
        self.file.set_len(target)?;
        self.allocated.store(target, Ordering::SeqCst);
        Ok(())
    }

    pub fn id(&self) -> u32 {
        self.volume_id
    }

    /// Counts this volume's disk writes, reads and payload copies into `work`.
    pub fn durability(&self) -> Durability {
        Durability::from_code(self.durability.load(Ordering::Relaxed))
    }

    pub fn set_durability(&self, mode: Durability) {
        self.durability.store(mode.code(), Ordering::Relaxed);
    }

    /// Syncs the volume, then the journal (two counted syncs), and marks every write that had
    /// finished before the sync started as durable.
    fn sync_files(&self) -> Result<(), VolumeError> {
        let poisoned_before = self.sync_state.lock().state.poisoned;
        match self.sync_files_once(!poisoned_before) {
            // The bytes are synced, but none of them is reported durable any more (#542).
            Ok(_) if poisoned_before => Err(Self::poisoned_error()),
            Ok(target) => {
                self.sync_event(SyncEvent::Synced { target });
                if self.sync_state.lock().state.poisoned {
                    return Err(Self::poisoned_error());
                }
                Ok(())
            }
            Err(SyncFailure { error, fsync }) => {
                // Only a failed sync poisons: a journal write that fails stays pending and is
                // written by the next sync (#184).
                if fsync {
                    self.sync_event(SyncEvent::SyncFailed);
                }
                Err(error)
            }
        }
    }

    /// Compaction's sync of the volume it copies from: as `sync_now`, but a poisoned volume
    /// is still synced as far as it goes and its live needles copied out (#542).
    pub fn sync_for_copy(&self) -> Result<(), VolumeError> {
        if !self.sync_state.lock().state.poisoned {
            return self.sync_files();
        }
        self.sync_files_once(false).map(|_| ()).map_err(|f| f.error)
    }

    /// One sync of the volume and the journal; returns the last write it covers. With
    /// `flush_journal` false the pending journal records stay unwritten: after a failed sync
    /// a record on disk could name a needle that is not (#412, #542), and recovery finds those
    /// needles by their header CRC instead.
    fn sync_files_once(&self, flush_journal: bool) -> Result<u64, SyncFailure> {
        let fsync = |error: VolumeError| SyncFailure { error, fsync: true };
        if self.fail_next_sync.swap(false, Ordering::SeqCst) {
            return Err(fsync(VolumeError::Io(std::io::Error::other("injected sync failure"))));
        }
        // A write's seq is taken after its record is queued, so every write up to `target` has
        // its record numbered below `limit`, and its bytes were written before this sync.
        let target = self.written_seq.load(Ordering::SeqCst);
        let limit = self.journal_pushed.load(Ordering::SeqCst);
        self.file.sync_data().map_err(|e| fsync(e.into()))?;
        self.work.disk_sync();
        // Records only after the volume sync: a record on disk names a needle on disk (#412).
        if flush_journal {
            self.flush_pending_journal(limit).map_err(|error| SyncFailure { error, fsync: false })?;
        }
        self.journal.sync_data().map_err(|e| fsync(e.into()))?;
        self.work.disk_sync();
        Ok(target)
    }

    /// Applies `event` to the shared sync state (`fsm::group_commit_step`) and carries out
    /// its action.
    fn sync_event(&self, event: SyncEvent) -> SyncAction {
        let mut to_wake: Vec<Waker> = Vec::new();
        let mut wake_blocking = false;
        let action = {
            let mut inner = self.sync_state.lock();
            let (next, action) = group_commit_step(inner.state, event);
            inner.state = next;
            if action == SyncAction::WakeWaiters {
                wake_blocking = inner.blocking_waiters > 0;
                let (synced, poisoned) = (inner.state.synced, inner.state.poisoned);
                to_wake = inner.waiter_event(WaiterEvent::SyncFinished { synced, poisoned });
            }
            action
        };
        if wake_blocking {
            self.sync_done.notify_all();
        }
        for waker in to_wake {
            waker.wake();
        }
        if action == SyncAction::Poison {
            // No new write lands here; the next write rolls the service to a new volume.
            let poisoned = self.volume_event(crate::fsm::VolumeEvent::Poison);
            debug_assert!(poisoned.is_ok(), "{:?}", poisoned);
        }
        action
    }

    fn poisoned_error() -> VolumeError {
        VolumeError::Io(std::io::Error::other("an earlier sync of this volume failed; its later writes are never reported durable (#542)"))
    }

    /// Appends one record to the `.idx` journal. A record that cannot be written stays pending
    /// and is written before the next one, or by the next sync (#184): recovery steps over a
    /// gap only through the journal, so a needle whose journal append failed would otherwise
    /// be lost at a restart when it sits after a gap. Scanning the gap for a header instead
    /// was rejected: a gap can hold a client's own bytes (an abandoned streamed PUT), and a
    /// header CRC is not a secret, so a planted header would come back as a real object.
    fn append_index(&self, key_hash: u64, offset: u64, total_len: u64, payload_size: u64, flags: u16, crc: u32) -> Result<(), VolumeError> {
        let mut rec = [0u8; IDX_RECORD];
        rec[0..8].copy_from_slice(&key_hash.to_le_bytes());
        rec[8..12].copy_from_slice(&self.volume_id.to_le_bytes());
        rec[12..20].copy_from_slice(&offset.to_le_bytes());
        rec[20..28].copy_from_slice(&total_len.to_le_bytes());
        rec[28..36].copy_from_slice(&payload_size.to_le_bytes());
        rec[36..38].copy_from_slice(&flags.to_le_bytes());
        rec[38..42].copy_from_slice(&crc.to_le_bytes());
        let mut pending = self.pending_journal.lock();
        let n = self.journal_pushed.fetch_add(1, Ordering::SeqCst);
        pending.push((n, rec));
        if self.fail_next_index.swap(false, Ordering::SeqCst) {
            return Err(VolumeError::Io(std::io::Error::other("injected index failure")));
        }
        Ok(())
    }

    /// Writes the pending journal records numbered below `limit` (#184, #412).
    fn flush_pending_journal(&self, limit: u64) -> Result<(), VolumeError> {
        let mut end = self.journal_end.lock();
        let mut pending = self.pending_journal.lock();
        write_pending(&*self.journal, &mut end, &mut pending, limit)
    }

    /// Payload bytes whose CRC the open checked: the needles the journal does not record (#412).
    pub fn payload_verified_at_open(&self) -> u64 {
        self.payload_verified_at_open
    }

    /// Tests: journal records not yet written.
    pub fn pending_journal_len(&self) -> usize {
        self.pending_journal.lock().len()
    }

    /// Syncs the volume and its journal now, whatever the durability mode.
    pub fn sync_now(&self) -> Result<(), VolumeError> {
        self.sync_files()
    }

    /// Returns once the write numbered `seq` is as durable as the volume's mode promises: on
    /// disk for `Group` and `Strict`, immediately for `Fast`. Blocking; call it off the async
    /// executor.
    pub fn make_durable(&self, seq: u64) -> Result<(), VolumeError> {
        self.make_durable_with_mode(seq, self.durability())
    }

    /// Returns once the write numbered `seq` is as durable as `mode` promises (#359).
    /// `Fast` returns immediately without advancing `synced` or waking group-commit waiters,
    /// so concurrent `Group` and `Strict` writes on the same volume keep their full sync
    /// guarantee. Blocking; call it off the async executor.
    pub fn make_durable_with_mode(&self, seq: u64, mode: Durability) -> Result<(), VolumeError> {
        match crate::fsm::durability_route(mode) {
            crate::fsm::DurabilityRoute::Done => Ok(()),
            crate::fsm::DurabilityRoute::SyncNow => {
                // A write durable before a failure stays durable, even when this sync fails or
                // the volume is poisoned (#542).
                let synced = self.sync_files();
                match (self.sync_event(SyncEvent::Check { seq }), synced) {
                    (SyncAction::Durable, _) => Ok(()),
                    (_, Err(e)) => Err(e),
                    (_, Ok(())) => Err(Self::poisoned_error()),
                }
            }
            crate::fsm::DurabilityRoute::Shared => {
                let mut inner = self.sync_state.lock();
                loop {
                    let (next, action) = group_commit_step(inner.state, SyncEvent::Request { seq });
                    inner.state = next;
                    match action {
                        SyncAction::Durable => return Ok(()),
                        SyncAction::Failed => return Err(Self::poisoned_error()),
                        SyncAction::Wait => {
                            inner.blocking_waiters += 1;
                            self.sync_done.wait(&mut inner);
                            inner.blocking_waiters -= 1;
                        }
                        SyncAction::StartSync => break,
                        SyncAction::WakeWaiters | SyncAction::Poison | SyncAction::None => {
                            unreachable!("Request gives {:?}", action)
                        }
                    }
                }
                drop(inner);
                let _guard = SyncerGuard(self);
                let synced = self.sync_files();
                match (self.sync_event(SyncEvent::Check { seq }), synced) {
                    (SyncAction::Durable, _) => Ok(()),
                    (_, Err(e)) => Err(e),
                    (_, Ok(())) => Err(Self::poisoned_error()),
                }
            }
        }
    }

    /// Asynchronously waits until the write numbered `seq` is as durable as the volume's mode
    /// promises. Only an elected `syncer` runs `sync_files` on the blocking pool; waiting `Group`
    /// writers suspend on targeted Tokio wakers instead of consuming blocking-pool threads (#557).
    pub async fn make_durable_async(self: &Arc<Self>, seq: u64) -> Result<(), VolumeError> {
        self.make_durable_async_with_mode(seq, self.durability()).await
    }

    /// Asynchronously waits until the write numbered `seq` is as durable as `mode` promises (#359).
    /// `Fast` ensures the background flusher is running and returns immediately without advancing
    /// `synced` or shortening the wait for any concurrent `Group` or `Strict` write.
    pub async fn make_durable_async_with_mode(
        self: &Arc<Self>,
        seq: u64,
        mode: Durability,
    ) -> Result<(), VolumeError> {
        match crate::fsm::durability_route(mode) {
            crate::fsm::DurabilityRoute::Done => {
                self.start_flusher(std::time::Duration::from_secs(1));
                Ok(())
            }
            crate::fsm::DurabilityRoute::SyncNow => {
                let blocking = Arc::clone(self);
                tokio::task::spawn_blocking(move || {
                    let synced = blocking.sync_files();
                    match (blocking.sync_event(SyncEvent::Check { seq }), synced) {
                        (SyncAction::Durable, _) => Ok(()),
                        (_, Err(e)) => Err(e),
                        (_, Ok(())) => Err(Self::poisoned_error()),
                    }
                })
                .await
                .map_err(|e| VolumeError::Io(io::Error::other(e.to_string())))?
            }
            crate::fsm::DurabilityRoute::Shared => {
                const DURABLE_WAIT_CAP: std::time::Duration = std::time::Duration::from_secs(30);
                let waited = match tokio::time::timeout(DURABLE_WAIT_CAP, DurableWait::new(self, seq)).await {
                    Ok(res) => res,
                    Err(_) => {
                        return Err(VolumeError::Io(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "group commit durability wait exceeded bounded hold cap",
                        )));
                    }
                };
                match waited {
                    GroupWaitResult::Durable => Ok(()),
                    GroupWaitResult::Failed => Err(Self::poisoned_error()),
                    GroupWaitResult::StartSync => {
                        let guard = OwnedSyncerGuard(Arc::clone(self));
                        tokio::task::spawn_blocking(move || {
                            let synced = guard.0.sync_files();
                            let res = match (guard.0.sync_event(SyncEvent::Check { seq }), synced) {
                                (SyncAction::Durable, _) => Ok(()),
                                (_, Err(e)) => Err(e),
                                (_, Ok(())) => Err(Self::poisoned_error()),
                            };
                            drop(guard);
                            res
                        })
                        .await
                        .map_err(|e| VolumeError::Io(io::Error::other(e.to_string())))?
                    }
                }
            }
        }
    }

    /// Syncs when a write is not yet durable. Returns whether it synced. The `Fast` mode's
    /// background flusher calls this; it is harmless in the other modes.
    pub fn flush_if_dirty(&self) -> Result<bool, VolumeError> {
        let st = self.sync_state.lock().state;
        // A poisoned volume's later writes are never marked durable, so syncing it again
        // every second would change nothing (#542).
        if st.poisoned || self.written_seq.load(Ordering::SeqCst) <= st.synced {
            return Ok(false);
        }
        self.sync_files()?;
        Ok(true)
    }

    /// Starts at most one thread that calls `flush_if_dirty` every `every` while the volume is
    /// alive. Safe to call repeatedly (idempotent) when global or per-bucket `Fast` writes land.
    pub fn start_flusher(self: &Arc<Self>, every: std::time::Duration) {
        if self.flusher_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(self);
        std::thread::spawn(move || loop {
            std::thread::sleep(every);
            match weak.upgrade() {
                Some(vm) => {
                    let _ = vm.flush_if_dirty();
                }
                None => return,
            }
        });
    }

    pub fn attach_work_counters(&mut self, work: Arc<WorkCounters>) {
        self.work = work;
    }

    pub fn work_counters(&self) -> Arc<WorkCounters> {
        Arc::clone(&self.work)
    }

    pub fn file(&self) -> Arc<Fs::File> {
        Arc::clone(&self.file)
    }

    pub fn current_offset(&self) -> u64 {
        self.current_offset.load(Ordering::SeqCst)
    }

    pub fn remap_count(&self) -> u64 {
        self.remap_count.load(Ordering::Relaxed)
    }

    pub fn is_sparse(&self) -> bool {
        self.is_sparse
    }

    pub fn get_or_remap(&self, required_end: u64) -> Result<Arc<Mmap>, VolumeError> {
        {
            let guard = self.mmap.read();
            if let Some(m) = &*guard {
                if m.len() as u64 >= required_end {
                    return Ok(Arc::clone(m));
                }
            }
        }
        let mut guard = self.mmap.write();
        if let Some(m) = &*guard {
            if m.len() as u64 >= required_end {
                return Ok(Arc::clone(m));
            }
        }
        let file_len = self.file.len()?;
        if file_len < required_end && file_len == 0 {
            return Err(VolumeError::TornNeedleAtOffset(required_end));
        }
        self.remap_count.fetch_add(1, Ordering::Relaxed);
        let mmap = self.file.map()?.ok_or_else(|| {
            VolumeError::Io(io::Error::new(io::ErrorKind::Unsupported, "this volume's files have no read mapping"))
        })?;
        let arc_m = Arc::new(mmap);
        *guard = Some(Arc::clone(&arc_m));
        Ok(arc_m)
    }

    pub fn write_needle(
        &self,
        bucket_id: u16,
        key: &str,
        payload: &[u8],
        flags: u16,
        etag_hi: u64,
        etag_lo: u64,
    ) -> Result<NeedleLocation, VolumeError> {
        self.write_needle_at(bucket_id, key, payload, flags, etag_hi, etag_lo, None)
    }

    /// The flags of a needle with this block, or `VolumeFull` (move to a newer volume) when
    /// this volume is older than format 3, which an older AwanFS would misread.
    fn attrs_flags(&self, attrs: &[u8], flags: u16) -> Result<u16, VolumeError> {
        if flags & crate::meta_index::FLAG_ATTR_UPDATE != 0 && self.format < 3 {
            return Err(VolumeError::VolumeFull { offset: self.current_offset.load(Ordering::SeqCst), len: 0 });
        }
        if attrs.is_empty() {
            return Ok(flags);
        }
        if attrs.len() > crate::attrs::MAX_BLOCK {
            return Err(VolumeError::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, "attributes block over 65535 bytes")));
        }
        if self.format < 3 || (attrs_needs_format_4(attrs) && self.format < 4) {
            return Err(VolumeError::VolumeFull { offset: self.current_offset.load(Ordering::SeqCst), len: 0 });
        }
        Ok(flags | crate::meta_index::FLAG_ATTRS)
    }

    /// `buf.len()` bytes at `at` with a positioned read through the page cache, for the needle
    /// at `needle`: a read past the end of the file is a torn needle. Small reads never map the
    /// volume (#612, owner decision option A): on Windows a mapping of the file being written made
    /// every `FlushFileBuffers` scale with the mapped pages, about 10x slower PUTs.
    fn read_needle_part(&self, needle: u64, at: u64, buf: &mut [u8]) -> Result<(), VolumeError> {
        self.work.disk_read();
        match self.file.read_at(at, buf) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(VolumeError::TornNeedleAtOffset(needle)),
            Err(e) => Err(e.into()),
        }
    }

    /// Reads and CRC-verifies the 64-byte needle header at `offset` with a positioned read (#612).
    pub fn read_header(&self, offset: u64) -> Result<NeedleHeader, VolumeError> {
        let mut hdr_bytes = [0u8; 64];
        self.read_needle_part(offset, offset, &mut hdr_bytes)?;
        NeedleHeader::decode(&hdr_bytes)
    }

    /// The attributes block of the needle at `offset` (empty for none), read with a positioned
    /// read and checked (`crate::attrs::Attrs::decode`). HEAD and GET read it only for
    /// rows flagged `FLAG_ATTRS` (#150).
    pub fn read_attrs(&self, offset: u64) -> Result<crate::attrs::Attrs, VolumeError> {
        let (header, first) = self.read_first_sector(offset)?;
        if header.attrs_len == 0 {
            return Ok(crate::attrs::Attrs::new());
        }
        let block = self.read_needle_range(offset, &first, header.attrs_start(), header.attrs_len as usize)?;
        crate::attrs::Attrs::decode(&block).map_err(|_| VolumeError::CorruptIndex)
    }

    /// Raw verified attributes block bytes for the needle at `offset` (empty if `attrs_len == 0`).
    pub fn read_attrs_raw(&self, offset: u64) -> Result<Vec<u8>, VolumeError> {
        let (header, first) = self.read_first_sector(offset)?;
        if header.attrs_len == 0 {
            return Ok(Vec::new());
        }
        let block = self.read_needle_range(offset, &first, header.attrs_start(), header.attrs_len as usize)?;
        crate::attrs::Attrs::decode(&block).map_err(|_| VolumeError::CorruptIndex)?;
        Ok(block)
    }

    /// The needle's first sector with its header decoded, in one positioned read. A complete
    /// needle is padded to whole sectors, so its first sector is always in the file; the header,
    /// key, attributes and a small payload are usually all in it (#612).
    fn read_first_sector(&self, offset: u64) -> Result<(NeedleHeader, Vec<u8>), VolumeError> {
        let mut first = vec![0u8; SECTOR_SIZE];
        self.read_needle_part(offset, offset, &mut first)?;
        let mut hdr_bytes = [0u8; 64];
        hdr_bytes.copy_from_slice(&first[..64]);
        Ok((NeedleHeader::decode(&hdr_bytes)?, first))
    }

    /// `len` bytes from `start` in the needle at `offset`: the part inside `first` (its first
    /// sector) is copied, and only the rest is read.
    fn read_needle_range(&self, offset: u64, first: &[u8], start: usize, len: usize) -> Result<Vec<u8>, VolumeError> {
        let mut out = vec![0u8; len];
        let have = first.len().saturating_sub(start).min(len);
        if have > 0 {
            out[..have].copy_from_slice(&first[start..start + have]);
        }
        if have < len {
            self.read_needle_part(offset, offset + (start + have) as u64, &mut out[have..])?;
        }
        Ok(out)
    }

    /// `write_needle` with a given creation time: a version id, kept by compaction (#31).
    #[allow(clippy::too_many_arguments)]
    pub fn write_needle_at(
        &self,
        bucket_id: u16,
        key: &str,
        payload: &[u8],
        flags: u16,
        etag_hi: u64,
        etag_lo: u64,
        created_at: Option<u64>,
    ) -> Result<NeedleLocation, VolumeError> {
        self.write_needle_with_attrs(bucket_id, key, &[], payload, flags, etag_hi, etag_lo, created_at)
    }

    /// `write_needle_at` with an attributes block (`crate::attrs`, format 3, #150). A needle
    /// with a block is flagged `FLAG_ATTRS` and goes only into a format 3 volume.
    #[allow(clippy::too_many_arguments)]
    pub fn write_needle_with_attrs(
        &self,
        bucket_id: u16,
        key: &str,
        attrs: &[u8],
        payload: &[u8],
        flags: u16,
        etag_hi: u64,
        etag_lo: u64,
        created_at: Option<u64>,
    ) -> Result<NeedleLocation, VolumeError> {
        let key_bytes = key.as_bytes();
        if key_bytes.len() > u16::MAX as usize || attrs.len() > u16::MAX as usize {
            return Err(VolumeError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "needle key or attrs exceeds maximum supported length",
            )));
        }
        let flags = self.attrs_flags(attrs, flags)?;
        let key_len = key_bytes.len() as u16;
        let payload_size = payload.len() as u64;
        let key_hash = xxh3_64(key_bytes);
        let payload_crc32c = crc32c::crc32c(payload);

        let p_start = 64 + key_bytes.len() + attrs.len();
        let raw_len = p_start + payload.len();
        let total_len = (raw_len.div_ceil(SECTOR_SIZE) * SECTOR_SIZE) as u64;

        let mut buf = self.needle_buffer(total_len as usize);

        let now = created_at.unwrap_or_else(|| self.clock.now_ns());
        let mut header = NeedleHeader {
            magic: NEEDLE_MAGIC,
            header_crc32c: 0,
            payload_crc32c,
            flags,
            bucket_id,
            key_len,
            attrs_len: attrs.len() as u16,
            key_hash,
            payload_size,
            created_at_ns: now,
            etag_hi,
            etag_lo,
            reserved2: 0,
        };

        let mut hdr_bytes = [0u8; 64];
        header.encode(&mut hdr_bytes);

        // Compute CRC32C over offset 8..64
        let header_crc = crc32c::crc32c(&hdr_bytes[8..64]);
        header.header_crc32c = header_crc;
        header.encode(&mut hdr_bytes);

        buf[0..64].copy_from_slice(&hdr_bytes);
        buf[64..64 + key_bytes.len()].copy_from_slice(key_bytes);
        buf[64 + key_bytes.len()..p_start].copy_from_slice(attrs);
        buf[p_start..raw_len].copy_from_slice(payload);
        self.work.payload_copy(payload.len() as u64);
        if total_len as usize > raw_len {
            buf[raw_len..total_len as usize].fill(0);
        }

        // Counted from before the reservation to the end of this function (#167).
        let _in_flight = self.enter_write(total_len)?;
        // A WORM volume never reuses space: a needle that would end past the span is refused,
        // and the reserved range stays unused, so later writes are refused too.
        let offset = self.current_offset.fetch_add(total_len, Ordering::SeqCst);
        if offset + total_len > self.max_span() {
            return Err(VolumeError::VolumeFull { offset, len: total_len });
        }
        let written = if self.fail_next_write.swap(false, Ordering::SeqCst) {
            Err(VolumeError::Io(std::io::Error::other("injected write failure")))
        } else {
            // Write payload tail sectors before sector 0 (NeedleHeader) so a crash never leaves
            // a valid header pointing at unwritten tail sectors (matching NeedleWriter::finish).
            self.ensure_allocated(offset + total_len).and_then(|()| {
                let needle = &buf[..total_len as usize];
                if total_len > SECTOR_SIZE as u64 {
                    self.file.write_aligned_at(offset + SECTOR_SIZE as u64, &needle[SECTOR_SIZE..])?;
                    self.file.write_aligned_at(offset, &needle[..SECTOR_SIZE])?;
                } else {
                    self.file.write_aligned_at(offset, needle)?;
                }
                Ok(())
            })
        };
        if let Err(e) = written {
            self.gaps.lock().insert(offset, total_len);
            return Err(e);
        }
        self.work.disk_write(total_len);

        self.committed_end.fetch_max(offset + total_len, Ordering::SeqCst);
        let journaled = self.append_index(key_hash, offset, total_len, payload_size, flags, payload_crc32c);
        let seq = self.written_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let loc = NeedleLocation {
            volume_id: self.volume_id,
            offset,
            total_len,
            payload_size,
            payload_crc32c,
            seq,
        };
        match journaled {
            Ok(()) => Ok(loc),
            Err(e) => Err(VolumeError::AfterRecord { loc, flags, cause: format!("{:?}", e) }),
        }
    }

    /// Relocates an intact needle at `src_offset` from `src` into this volume, using
    /// copy-on-write cloning (`VolFile::clone_range_from`) when supported and falling back
    /// automatically in-place at the same reserved offset on unsupported filesystems or
    /// per-call errors without leaving gaps (#524).
    ///
    /// Tail sectors `[SECTOR_SIZE..total_len)` always land before sector 0 (header) so a crash
    /// never leaves a valid header pointing at unwritten payload sectors. Returns `(loc, cloned)`.
    pub fn copy_needle_from(
        &self,
        src: &VolumeManager<Fs>,
        src_offset: u64,
        hdr: &NeedleHeader,
    ) -> Result<(NeedleLocation, bool), VolumeError> {
        let total_len = hdr.total_len();
        if hdr.magic != NEEDLE_MAGIC || total_len == 0 || !total_len.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(VolumeError::CorruptIndex);
        }
        let needed = needed_format_for_flags(hdr.flags, hdr.attrs_len > 0)
            .max(if hdr.attrs_len > 0 && src.format >= 4 { 4 } else { 1 });
        if needed > self.format {
            return Err(VolumeError::VolumeFull {
                offset: self.current_offset.load(Ordering::SeqCst),
                len: total_len,
            });
        }

        // Counted from before the reservation to the end of this function (#167).
        let _in_flight = self.enter_write(total_len)?;
        let offset = self.current_offset.fetch_add(total_len, Ordering::SeqCst);
        if offset + total_len > self.max_span() {
            return Err(VolumeError::VolumeFull { offset, len: total_len });
        }

        let cloned = if self.reflink_supported.load(Ordering::Relaxed) {
            let clone_res = if total_len > SECTOR_SIZE as u64 {
                self.file
                    .clone_range_from(
                        &src.file,
                        src_offset + SECTOR_SIZE as u64,
                        total_len - SECTOR_SIZE as u64,
                        offset + SECTOR_SIZE as u64,
                    )
                    .and_then(|()| {
                        self.file.clone_range_from(&src.file, src_offset, SECTOR_SIZE as u64, offset)
                    })
            } else {
                self.file.clone_range_from(&src.file, src_offset, total_len, offset)
            };
            match clone_res {
                Ok(()) => {
                    self.allocated.fetch_max(offset + total_len, Ordering::SeqCst);
                    true
                }
                Err(ref e) if is_reflink_permanent_unsupported(e) => {
                    self.reflink_supported.store(false, Ordering::Relaxed);
                    false
                }
                Err(ref e) if is_reflink_per_call_fallback(e) => false,
                Err(e) => {
                    self.gaps.lock().insert(offset, total_len);
                    return Err(VolumeError::Io(e));
                }
            }
        } else {
            false
        };

        if !cloned {
            if let Err(e) = self.copy_aligned_tail_then_header(src, src_offset, offset, total_len) {
                self.gaps.lock().insert(offset, total_len);
                return Err(e);
            }
            self.work.disk_write(total_len);
            self.work.payload_copy(hdr.payload_size);
        }

        let journaled = self.append_index(
            hdr.key_hash,
            offset,
            total_len,
            hdr.payload_size,
            hdr.flags,
            hdr.payload_crc32c,
        );
        self.committed_end.fetch_max(offset + total_len, Ordering::SeqCst);
        let seq = self.written_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let loc = NeedleLocation {
            volume_id: self.volume_id,
            offset,
            total_len,
            payload_size: hdr.payload_size,
            payload_crc32c: hdr.payload_crc32c,
            seq,
        };
        match journaled {
            Ok(()) => Ok((loc, cloned)),
            Err(e) => Err(VolumeError::AfterRecord { loc, flags: hdr.flags, cause: format!("{:?}", e) }),
        }
    }

    fn copy_aligned_tail_then_header(
        &self,
        src: &VolumeManager<Fs>,
        src_offset: u64,
        dst_offset: u64,
        total_len: u64,
    ) -> Result<(), VolumeError> {
        if self.fail_next_write.swap(false, Ordering::SeqCst) {
            return Err(VolumeError::Io(io::Error::other(
                "injected write failure",
            )));
        }
        self.ensure_allocated(dst_offset + total_len)?;
        let mut head = AlignedBuffer::new(SECTOR_SIZE);
        src.read_aligned(src_offset, &mut head)?;
        if total_len > SECTOR_SIZE as u64 {
            const COPY_CHUNK: usize = 1024 * 1024;
            let buf_len = ((total_len - SECTOR_SIZE as u64) as usize).min(COPY_CHUNK);
            let mut chunk = AlignedBuffer::new(buf_len);
            let mut pos = SECTOR_SIZE as u64;
            while pos < total_len {
                let len = ((total_len - pos) as usize).min(buf_len);
                src.read_aligned(src_offset + pos, &mut chunk[..len])?;
                self.file.write_aligned_at(dst_offset + pos, &chunk[..len])?;
                pos += len as u64;
            }
        }
        self.file.write_aligned_at(dst_offset, &head)?;
        self.allocated.fetch_max(dst_offset + total_len, Ordering::SeqCst);
        Ok(())
    }

    /// Starts a needle whose payload arrives in pieces (#36). The space is reserved now; the
    /// payload is written in `STREAM_CHUNK` pieces as it arrives, and the first sector, which
    /// holds the header with the payload CRC, is written last by `NeedleWriter::finish`.
    /// A writer dropped before `finish` leaves a gap that recovery steps over (#38).
    pub fn begin_needle(self: &Arc<Self>, bucket_id: u16, key: &str, payload_size: u64, flags: u16) -> Result<NeedleWriter<Fs>, VolumeError> {
        self.begin_needle_with_attrs(bucket_id, key, &[], payload_size, flags)
    }

    /// `begin_needle` with an attributes block, written before the payload (#150).
    pub fn begin_needle_with_attrs(self: &Arc<Self>, bucket_id: u16, key: &str, attrs: &[u8], payload_size: u64, flags: u16) -> Result<NeedleWriter<Fs>, VolumeError> {
        let key_len = key.len();
        if key_len > SECTOR_SIZE - 64 || attrs.len() > u16::MAX as usize {
            return Err(VolumeError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "needle key or attrs exceeds maximum supported length",
            )));
        }
        let flags = self.attrs_flags(attrs, flags)?;
        let data_start = 64 + key_len as u64 + attrs.len() as u64;
        let total_len = (data_start + payload_size).div_ceil(SECTOR_SIZE as u64) * SECTOR_SIZE as u64;
        // Counted until the writer is dropped, after its header is written or it is abandoned
        // (#167). `forget` hands the count to the writer below.
        let in_flight = self.enter_write(total_len)?;
        let offset = self.current_offset.fetch_add(total_len, Ordering::SeqCst);
        if offset + total_len > self.max_span() {
            return Err(VolumeError::VolumeFull { offset, len: total_len });
        }
        // A gap until `finish` indexes it, whatever happens to the writer.
        self.gaps.lock().insert(offset, total_len);
        if self.fail_next_write.swap(false, Ordering::SeqCst) {
            return Err(VolumeError::Io(std::io::Error::other("injected write failure")));
        }
        // The whole needle at once: its chunks then never extend the file (#178).
        self.ensure_allocated(offset + total_len)?;
        let mut first = AlignedBuffer::new(SECTOR_SIZE);
        first.fill(0);
        let mut writer = NeedleWriter {
            vm: Arc::clone(self),
            bucket_id,
            key: key.to_string(),
            flags,
            offset,
            total_len,
            payload_size,
            attrs_len: attrs.len() as u16,
            data_start,
            written: 0,
            crc: 0,
            first,
            chunk: AlignedBuffer::new(STREAM_CHUNK),
            chunk_start: SECTOR_SIZE as u64,
            chunk_fill: 0,
            created_at: None,
            state: crate::fsm::NeedleState::Receiving { declared: payload_size, written: 0 },
            _inflight: self.work.hold_inflight((STREAM_CHUNK + SECTOR_SIZE) as u64),
        };
        // The writer now owns the count: its `Drop` gives it back.
        std::mem::forget(in_flight);
        // The block goes where it belongs in the image: into sector 0 when it fits, the rest
        // through the chunk buffer like payload bytes.
        writer.place(64 + key_len as u64, attrs)?;
        Ok(writer)
    }

    /// Counts a write that is about to reserve an offset, or refuses it with `VolumeFull`
    /// when the volume is sealed, so the caller moves to the active volume. The count goes up
    /// before `sealed` is read, and `seal` sets `sealed` before compaction reads the count
    /// (both SeqCst): either the write sees the seal, or compaction sees the write.
    fn enter_write(&self, len: u64) -> Result<InFlight<'_>, VolumeError> {
        self.writers_in_flight.fetch_add(1, Ordering::SeqCst);
        let guard = InFlight(&self.writers_in_flight);
        if self.volume_event(crate::fsm::VolumeEvent::Reserve).is_err() {
            return Err(VolumeError::VolumeFull { offset: self.current_offset.load(Ordering::SeqCst), len });
        }
        Ok(guard)
    }

    /// No reservation lands in this volume after this returns (#167). Compaction seals the
    /// volume it is about to list; writers still holding it are sent to the active volume.
    pub fn seal(&self) {
        let sealed = self.volume_event(crate::fsm::VolumeEvent::Seal);
        debug_assert!(sealed.is_ok(), "seal refused: {:?}", sealed);
    }

    /// Where this volume is in its life (#539).
    pub fn phase(&self) -> crate::fsm::VolumePhase {
        crate::fsm::VolumePhase::from_code(self.phase.load(Ordering::SeqCst))
    }

    /// Applies `event` to this volume's phase (`fsm::volume_step`) and carries out its action.
    /// The phase is stored only when it changes, so a write's `Reserve` is a load, not a store.
    /// `in_flight` is read after the phase, both SeqCst: a write counts itself before it reads
    /// the phase, and compaction seals before it reads the count, so either the write sees the
    /// seal or compaction sees the write.
    pub fn volume_event(&self, event: crate::fsm::VolumeEvent) -> Result<crate::fsm::VolumeAction, crate::fsm::Refusal> {
        use crate::fsm::{volume_step, VolumeAction, VolumePhase, VolumeState};
        let mut current = self.phase.load(Ordering::SeqCst);
        loop {
            let state = VolumeState { phase: VolumePhase::from_code(current), in_flight: self.writers_in_flight.load(Ordering::SeqCst) };
            let (next, action) = volume_step(state, event)?;
            if next.code() != current {
                if let Err(actual) = self.phase.compare_exchange(current, next.code(), Ordering::SeqCst, Ordering::SeqCst) {
                    current = actual;
                    continue;
                }
            }
            if action == VolumeAction::RetireBuffers {
                self.retire_write_buffers();
            }
            return Ok(action);
        }
    }

    /// Drops all pooled needle buffers and prevents buffers returned later (from in-flight
    /// writes that finished after rollover or seal) from being re-pooled (#527).
    pub fn retire_write_buffers(&self) {
        let mut pool = self.write_pool.lock();
        pool.retired = true;
        pool.bufs.clear();
        pool.bytes = 0;
    }

    /// Bytes currently retained in this volume's needle write buffer pool (#527).
    pub fn pooled_bytes(&self) -> usize {
        self.write_pool.lock().bytes
    }

    /// Needle buffers allocated for whole-needle writes, not reused from the pool (#454).
    pub fn needle_buffer_allocs(&self) -> u64 {
        self.needle_buffer_allocs.load(Ordering::Relaxed)
    }

    /// A buffer of at least `len` bytes (a multiple of the sector size) for one needle. Its
    /// bytes are not zeroed: the caller writes every byte it sends to disk.
    fn needle_buffer(&self, len: usize) -> PooledBuffer<'_> {
        let class = len.div_ceil(WRITE_POOL_STEP) * WRITE_POOL_STEP;
        let reused = {
            let mut pool = self.write_pool.lock();
            match pool.bufs.iter().position(|b| b.len() == class) {
                Some(i) => {
                    let b = pool.bufs.remove(i).expect("index from position");
                    pool.bytes -= b.len();
                    Some(b)
                }
                None => None,
            }
        };
        let buf = reused.unwrap_or_else(|| {
            self.needle_buffer_allocs.fetch_add(1, Ordering::Relaxed);
            AlignedBuffer::new(class)
        });
        PooledBuffer { pool: &self.write_pool, buf: Some(buf) }
    }

    /// Writes that reserved an offset here and have not written their header yet.
    pub fn writers_in_flight(&self) -> usize {
        self.writers_in_flight.load(Ordering::SeqCst)
    }

    /// Reads a needle payload as a zero-copy Bytes slice directly from the memory map.
    pub fn read_needle_bytes(
        &self,
        _volume_id: u32,
        offset: u64,
        expected_payload_crc: u32,
    ) -> Result<Bytes, VolumeError> {
        let payload = self.needle_payload_unverified(offset)?;
        let actual_crc = crc32c::crc32c(&payload);
        self.work.payload_verify(payload.len() as u64);
        if actual_crc != expected_payload_crc {
            return Err(VolumeError::CrcMismatch {
                expected: expected_payload_crc,
                actual: actual_crc,
            });
        }
        Ok(payload)
    }

    /// Reads a needle payload from the mapping and verifies `bucket_id` and `payload_crc32c`
    /// stored in its 64-byte CRC-protected header (#323, Decision 7A).
    pub fn read_needle_bytes_verified(&self, bucket_id: u32, offset: u64) -> Result<Bytes, VolumeError> {
        self.read_needle_bytes_checked(bucket_id, None, offset)
    }

    /// Reads a needle payload from the mapping and verifies `bucket_id`, `key_hash`, and
    /// `payload_crc32c` against its CRC-protected header (#203).
    pub fn read_needle_bytes_for_key(
        &self,
        bucket_id: u32,
        key_hash: u64,
        offset: u64,
    ) -> Result<Bytes, VolumeError> {
        self.read_needle_bytes_checked(bucket_id, Some(key_hash), offset)
    }

    fn read_needle_bytes_checked(
        &self,
        bucket_id: u32,
        expected_key_hash: Option<u64>,
        offset: u64,
    ) -> Result<Bytes, VolumeError> {
        let (header, payload) = self.needle_header_and_payload_unverified(offset)?;
        if header.bucket_id != bucket_id as u16 {
            return Err(VolumeError::CorruptIndex);
        }
        if let Some(kh) = expected_key_hash {
            if header.key_hash != kh {
                return Err(VolumeError::CorruptIndex);
            }
        }
        let actual_crc = crc32c::crc32c(&payload);
        self.work.payload_verify(payload.len() as u64);
        if actual_crc != header.payload_crc32c {
            return Err(VolumeError::CrcMismatch {
                expected: header.payload_crc32c,
                actual: actual_crc,
            });
        }
        Ok(payload)
    }

    /// Where the payload of the needle at `local` starts in the file, and its length, from
    /// one aligned read of its header sector: no mapping (#155).
    pub fn payload_extent(&self, local: u64) -> Result<(u64, u64), VolumeError> {
        let mut buf = AlignedBuffer::new(SECTOR_SIZE);
        self.read_aligned(local, &mut buf)?;
        let mut hdr_bytes = [0u8; 64];
        hdr_bytes.copy_from_slice(&buf[0..64]);
        let header = NeedleHeader::decode(&hdr_bytes)?;
        Ok((local + header.payload_start() as u64, header.payload_size))
    }

    /// Like `payload_extent`, also returning the header's `payload_crc32c` and checking
    /// `bucket_id` from the same aligned header-sector read (#323, Decision 7A).
    pub fn payload_extent_with_crc(&self, bucket_id: u32, local: u64) -> Result<(u64, u64, u32), VolumeError> {
        let mut buf = AlignedBuffer::new(SECTOR_SIZE);
        self.read_aligned(local, &mut buf)?;
        let mut hdr_bytes = [0u8; 64];
        hdr_bytes.copy_from_slice(&buf[0..64]);
        let header = NeedleHeader::decode(&hdr_bytes)?;
        if header.bucket_id != bucket_id as u16 {
            return Err(VolumeError::CorruptIndex);
        }
        Ok((local + header.payload_start() as u64, header.payload_size, header.payload_crc32c))
    }

    /// Like `payload_extent_with_crc`, reading the 64-byte needle header through the page-cache
    /// handle into a stack buffer (avoiding a 4096B aligned heap allocation) for Linux
    /// `sendfile(2)` GETs (#767). Verifies needle magic, header CRC32C, and `bucket_id`.
    pub fn payload_extent_cached(&self, bucket_id: u32, local: u64) -> Result<(u64, u64, u32), VolumeError> {
        let mut hdr_bytes = [0u8; 64];
        self.read_cached(local, &mut hdr_bytes)?;
        let header = NeedleHeader::decode(&hdr_bytes)?;
        if header.bucket_id != bucket_id as u16 {
            return Err(VolumeError::CorruptIndex);
        }
        Ok((local + header.payload_start() as u64, header.payload_size, header.payload_crc32c))
    }

    /// A positioned read of `buf.len()` bytes at `offset` through the page cache: any offset
    /// and length. Repeat reads of a hot object come from memory, and the pages do not count
    /// in the RSS as mapped pages do (#155).
    pub fn read_cached(&self, offset: u64, buf: &mut [u8]) -> Result<(), VolumeError> {
        self.work.disk_read();
        self.file.read_at(offset, buf)?;
        Ok(())
    }

    /// A positioned read of `buf.len()` bytes at `offset`, both sector aligned, with direct
    /// I/O: the bytes do not stay in the page cache, so they do not add to the RSS (#155).
    /// Concurrent reads do not share a file cursor.
    pub fn read_aligned(&self, offset: u64, buf: &mut [u8]) -> Result<(), VolumeError> {
        self.work.disk_read();
        self.file.read_aligned_at(offset, buf)?;
        Ok(())
    }

    /// Calls `f` with the payload of the needle at `offset`, in pieces of at most
    /// `STREAM_CHUNK`, read with aligned reads into one buffer: not through the mapping, so
    /// copying a large needle does not fault it into the RSS (#185). The payload CRC is
    /// computed as it is read; on a mismatch the error comes after the last piece, so the
    /// caller must not commit what `f` built before this returns `Ok`.
    pub fn copy_payload<F>(&self, offset: u64, expected_payload_crc: u32, mut f: F) -> Result<u64, VolumeError>
    where
        F: FnMut(&[u8]) -> Result<(), VolumeError>,
    {
        let mut buf = AlignedBuffer::new(STREAM_CHUNK);
        self.work.disk_read();
        self.file.read_aligned_at(offset, &mut buf[..SECTOR_SIZE])?;
        let mut hdr_bytes = [0u8; 64];
        hdr_bytes.copy_from_slice(&buf[0..64]);
        let header = NeedleHeader::decode(&hdr_bytes)?;
        // After the key and the attributes block (#150).
        let p_start = header.payload_start() as u64;
        let p_end = p_start + header.payload_size;
        let total_len = header.total_len();
        let mut crc = 0u32;
        let mut pos = 0u64;
        while pos < total_len {
            let n = (STREAM_CHUNK as u64).min(total_len - pos) as usize;
            if pos > 0 {
                self.work.disk_read();
                self.file.read_aligned_at(offset + pos, &mut buf[..n])?;
            } else if n > SECTOR_SIZE {
                self.work.disk_read();
                self.file.read_aligned_at(offset, &mut buf[..n])?;
            }
            let lo = p_start.max(pos);
            let hi = p_end.min(pos + n as u64);
            if lo < hi {
                let piece = &buf[(lo - pos) as usize..(hi - pos) as usize];
                crc = crc32c::crc32c_append(crc, piece);
                f(piece)?;
            }
            pos += n as u64;
        }
        self.work.payload_verify(header.payload_size);
        if crc != expected_payload_crc {
            return Err(VolumeError::CrcMismatch { expected: expected_payload_crc, actual: crc });
        }
        Ok(header.payload_size)
    }

    /// Decodes the CRC-protected 64-byte needle header and returns it with the payload, read with
    /// positioned reads and not checked (#323, #612). Callers read objects up to 4 MiB, multipart
    /// manifests and attribute updates this way; larger payloads stream (`copy_payload`,
    /// `large_payload_body`).
    pub fn needle_header_and_payload_unverified(&self, offset: u64) -> Result<(NeedleHeader, Bytes), VolumeError> {
        let (header, first) = self.read_first_sector(offset)?;
        let (start, len) = (header.payload_start(), header.payload_size as usize);
        if start + len <= first.len() {
            // A copy of its own: a slice would keep the whole sector alive in the payload cache.
            return Ok((header, Bytes::copy_from_slice(&first[start..start + len])));
        }
        let payload = self.read_needle_range(offset, &first, start, len)?;
        Ok((header, Bytes::from(payload)))
    }

    /// A needle's payload as a slice of the mapping, with its header checked and its bytes
    /// not: nothing of the payload is read. For objects above 4 MiB, which are checksummed
    /// while they are sent, and for ranges of them, which are not checksummed (#155,
    /// decision 46). Everything else reads through `read_needle_bytes`.
    pub fn needle_payload_unverified(&self, offset: u64) -> Result<Bytes, VolumeError> {
        self.needle_header_and_payload_unverified(offset).map(|(_, payload)| payload)
    }

    /// Whether `p` points into this volume's current mapping. A payload the write path never
    /// read back is not in it (#126): writes go through `AlignedFile` with direct I/O, so
    /// reading a payload through the mapping faults it in from disk and adds it to the RSS.
    pub fn maps(&self, p: *const u8) -> bool {
        self.mmap.read().as_ref().is_some_and(|m| {
            let base = m.as_ptr() as usize;
            (base..base + m.len()).contains(&(p as usize))
        })
    }

    pub fn read_needle(
        &self,
        volume_id: u32,
        offset: u64,
        expected_payload_crc: u32,
    ) -> Result<Vec<u8>, VolumeError> {
        let bytes = self.read_needle_bytes(volume_id, offset, expected_payload_crc)?;
        self.work.payload_copy(bytes.len() as u64);
        Ok(bytes.to_vec())
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn offset(&self) -> u64 {
        self.current_offset.load(Ordering::SeqCst)
    }

    /// Safe `ReplayFrom` watermark for metadata checkpoints (#604): highest offset of a needle
    /// whose bytes landed in the volume, excluding unwritten trailing reservations that disappear
    /// when reopen scans `current_offset` back to the last intact needle.
    pub fn committed_end(&self) -> u64 {
        self.committed_end.load(Ordering::SeqCst)
    }

    /// Scans the volume sequentially from superblock offset to EOF, validating headers
    /// and invoking `visitor(bucket_id, key, offset, size, etag_hi, etag_lo, flags, payload_crc32c)`.
    pub fn recover_needles<F>(&self, mut visitor: F) -> Result<(), VolumeError>
    where
        F: FnMut(u16, String, u64, u64, u64, u64, u16, u32),
    {
        self.scan_needles(|n| visitor(n.bucket_id, n.key, n.offset, n.payload_size, n.etag_hi, n.etag_lo, n.flags, n.payload_crc32c))
    }

    /// `recover_needles` with every header field the replay needs, creation time included.
    pub fn scan_needles<F>(&self, mut visitor: F) -> Result<(), VolumeError>
    where
        F: FnMut(ScannedNeedle),
    {
        match self.try_scan_needles(|n| {
            visitor(n);
            Ok::<(), std::convert::Infallible>(())
        })? {
            Ok(()) => Ok(()),
            Err(never) => match never {},
        }
    }

    fn jump_gap_after(&self, scan_offset: u64) -> Option<u64> {
        if let Some(len) = self.gaps.lock().get(&scan_offset).copied() {
            return Some(scan_offset + len);
        }
        if let Some(len) = self.open_gaps.get(&scan_offset).copied() {
            return Some(scan_offset + len);
        }
        let j_end = *self.journal_end.lock();
        if self.max_indexed_at_open.is_some_and(|m| scan_offset < m) || j_end > self.journal_len_at_open {
            if let Ok(Some(next)) = next_indexed_in_journal(&*self.journal, j_end, scan_offset) {
                return Some(next);
            }
        }
        None
    }

    /// Streams needles in exact offset order directly to `visitor`, propagating any visitor error
    /// without buffering the volume's records in memory (#323).
    pub fn try_scan_needles<E, F>(&self, mut visitor: F) -> Result<Result<(), E>, VolumeError>
    where
        F: FnMut(ScannedNeedle) -> Result<(), E>,
    {
        // The written end, not the file's length: a growing volume holds up to one growth
        // step of zeros past it (#178).
        let file_len = self.file.len()?.min(self.current_offset.load(Ordering::SeqCst));
        let mut scan_offset = SECTOR_SIZE as u64;
        let mut window = AlignedScanWindow::new(&*self.file, file_len, Some(&self.work));

        while let Some(sector) = window.read_at(scan_offset, SECTOR_SIZE)? {
            if let Some(len) = self
                .gaps
                .lock()
                .get(&scan_offset)
                .copied()
                .or_else(|| self.open_gaps.get(&scan_offset).copied())
            {
                if len > 0 {
                    if len > SCAN_BATCH_BYTES as u64 {
                        window.cap_next_refill(SKIP_REFILL_BYTES);
                    }
                    scan_offset += len;
                    continue;
                }
            }
            let mut header_bytes = [0u8; 64];
            header_bytes.copy_from_slice(&sector[0..64]);

            let hdr = match NeedleHeader::decode(&header_bytes) {
                Ok(h) => h,
                Err(_) => match self.jump_gap_after(scan_offset) {
                    Some(next) => {
                        if next.saturating_sub(scan_offset) > SCAN_BATCH_BYTES as u64 {
                            window.cap_next_refill(SKIP_REFILL_BYTES);
                        }
                        scan_offset = next;
                        continue;
                    }
                    None => break,
                },
            };

            let Some(total_len) = hdr.checked_total_len() else {
                match self.jump_gap_after(scan_offset) {
                    Some(next) => {
                        if next.saturating_sub(scan_offset) > SCAN_BATCH_BYTES as u64 {
                            window.cap_next_refill(SKIP_REFILL_BYTES);
                        }
                        scan_offset = next;
                        continue;
                    }
                    None => break,
                }
            };

            if scan_offset.checked_add(total_len).is_none_or(|end| end > file_len) {
                match self.jump_gap_after(scan_offset) {
                    Some(next) => {
                        if next.saturating_sub(scan_offset) > SCAN_BATCH_BYTES as u64 {
                            window.cap_next_refill(SKIP_REFILL_BYTES);
                        }
                        scan_offset = next;
                        continue;
                    }
                    None => break,
                }
            }

            let fast_sse_plaintext_size = if hdr.attrs_len > 0
                && hdr.flags
                    & (crate::meta_index::FLAG_MULTIPART
                        | crate::meta_index::FLAG_ATTR_UPDATE
                        | crate::meta_index::FLAG_TOMBSTONE
                        | crate::meta_index::FLAG_VERSION_DELETE)
                    == 0
                && hdr.payload_start() <= SECTOR_SIZE
            {
                let a_start = hdr.attrs_start();
                let p_start = hdr.payload_start();
                crate::attrs::Attrs::raw_tag_value(&sector[a_start..p_start], crate::attrs::TAG_SSE)
                    .and_then(crate::sse::SseAttr::plaintext_size_from_raw)
            } else {
                None
            };

            let key_end = 64 + hdr.key_len as usize;
            let key_str = if key_end <= SECTOR_SIZE {
                String::from_utf8_lossy(&sector[64..key_end]).to_string()
            } else {
                let need_bytes = key_end.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
                let slice = match window.read_at(scan_offset, need_bytes)? {
                    Some(s) => s,
                    None => break,
                };
                String::from_utf8_lossy(&slice[64..key_end]).to_string()
            };

            let attr_update_payload = if hdr.flags & crate::meta_index::FLAG_ATTR_UPDATE != 0 {
                let p_start = hdr.payload_start();
                let p_end = p_start.saturating_add(hdr.payload_size as usize);
                let need_bytes = p_end.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
                if need_bytes <= SCAN_BATCH_BYTES {
                    window
                        .read_at(scan_offset, need_bytes)?
                        .and_then(|slice| {
                            let bytes = &slice[p_start..p_end];
                            (crc32c::crc32c(bytes) == hdr.payload_crc32c).then(|| bytes.to_vec())
                        })
                } else {
                    None
                }
            } else {
                None
            };

            let sse_plaintext_size = if fast_sse_plaintext_size.is_some() {
                fast_sse_plaintext_size
            } else if hdr.attrs_len > 0
                && hdr.flags
                    & (crate::meta_index::FLAG_MULTIPART
                        | crate::meta_index::FLAG_ATTR_UPDATE
                        | crate::meta_index::FLAG_TOMBSTONE
                        | crate::meta_index::FLAG_VERSION_DELETE)
                    == 0
                && hdr.payload_start() > SECTOR_SIZE
            {
                let a_start = hdr.attrs_start();
                let p_start = hdr.payload_start();
                let need_bytes = p_start.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
                window.read_at(scan_offset, need_bytes)?.and_then(|slice| {
                    crate::attrs::Attrs::raw_tag_value(&slice[a_start..p_start], crate::attrs::TAG_SSE)
                        .and_then(crate::sse::SseAttr::plaintext_size_from_raw)
                })
            } else {
                None
            };

            if let Err(e) = visitor(ScannedNeedle {
                bucket_id: hdr.bucket_id,
                key: key_str,
                offset: scan_offset,
                payload_size: hdr.payload_size,
                attrs_len: hdr.attrs_len,
                total_len,
                etag_hi: hdr.etag_hi,
                etag_lo: hdr.etag_lo,
                flags: hdr.flags,
                payload_crc32c: hdr.payload_crc32c,
                created_at_ns: hdr.created_at_ns,
                attr_update_payload,
                sse_plaintext_size,
                header: hdr.clone(),
            }) {
                return Ok(Err(e));
            }

            if total_len > SCAN_BATCH_BYTES as u64 {
                window.cap_next_refill(SKIP_REFILL_BYTES);
            }
            scan_offset += total_len;
        }

        Ok(Ok(()))
    }

    /// Opens a streaming, CRC32C-verifying reader over a committed needle payload using positioned
    /// reads (never mapping the volume or loading the whole payload into heap RAM, #862).
    pub fn open_needle_payload_reader(
        &self,
        bucket_id: u32,
        offset: u64,
    ) -> Result<NeedlePayloadReader<'_, Fs>, VolumeError> {
        let (payload_at, payload_size, expected_crc) = self.payload_extent_with_crc(bucket_id, offset)?;
        Ok(NeedlePayloadReader {
            vm: self,
            payload_at,
            payload_size,
            pos: 0,
            expected_crc,
            running_crc: 0,
            verified: payload_size == 0,
        })
    }

    /// Reads and CRC32C-verifies a needle payload using positioned reads (no volume mmap, #155).
    pub fn read_needle_unmapped_verified(&self, bucket_id: u32, offset: u64) -> Result<Bytes, VolumeError> {
        let mut hdr_sector = AlignedBuffer::new(SECTOR_SIZE);
        self.read_aligned(offset, &mut hdr_sector)?;
        let mut hdr_bytes = [0u8; 64];
        hdr_bytes.copy_from_slice(&hdr_sector[0..64]);
        let header = NeedleHeader::decode(&hdr_bytes)?;
        if header.bucket_id != bucket_id as u16 {
            return Err(VolumeError::CorruptIndex);
        }
        let p_start = header.payload_start() as u64;
        let len = header.payload_size as usize;
        let mut out = vec![0u8; len];
        if len > 0 {
            self.read_cached(offset + p_start, &mut out)?;
        }
        let actual = crc32c::crc32c(&out);
        self.work.payload_verify(len as u64);
        if actual != header.payload_crc32c {
            return Err(VolumeError::CrcMismatch {
                expected: header.payload_crc32c,
                actual,
            });
        }
        Ok(Bytes::from(out))
    }

    /// Reads `len` bytes starting at payload offset `start` of the needle at `offset` via
    /// positioned reads (no volume mmap, #155).
    pub fn read_needle_range_unmapped(
        &self,
        bucket_id: u32,
        offset: u64,
        start: u64,
        len: u64,
    ) -> Result<Bytes, VolumeError> {
        let (payload_at, payload_size, _) = self.payload_extent_with_crc(bucket_id, offset)?;
        if start.checked_add(len).is_none_or(|end| end > payload_size) {
            return Err(VolumeError::CorruptIndex);
        }
        let mut out = vec![0u8; len as usize];
        if len > 0 {
            self.read_cached(payload_at + start, &mut out)?;
        }
        Ok(Bytes::from(out))
    }

    /// Scrubs every committed needle in this volume at up to `rate_bytes_per_sec` (0 = unlimited)
    /// using positioned 1 MiB reads outside the volume mapping (#155).
    pub fn scrub_volume<F>(
        &self,
        rate_bytes_per_sec: u64,
        stop: &std::sync::atomic::AtomicBool,
        mut visitor: F,
    ) -> Result<(), VolumeError>
    where
        F: FnMut(ScrubNeedleResult),
    {
        let file_len = self.file.len()?.min(self.current_offset.load(Ordering::SeqCst));
        let mut scan_offset = SECTOR_SIZE as u64;
        let mut window = AlignedScanWindow::new(&*self.file, file_len, Some(&self.work));
        let started = std::time::Instant::now();
        let mut spent: u64 = 0;

        while scan_offset < file_len && !stop.load(Ordering::Relaxed) {
            if let Some(len) = self
                .gaps
                .lock()
                .get(&scan_offset)
                .copied()
                .or_else(|| self.open_gaps.get(&scan_offset).copied())
            {
                if len > 0 {
                    scan_offset += len;
                    continue;
                }
            }

            let Some(sector) = window.read_at(scan_offset, SECTOR_SIZE)? else {
                break;
            };
            spent = spent.saturating_add(SECTOR_SIZE as u64);
            pace_scrub(spent, started, rate_bytes_per_sec, stop);
            if stop.load(Ordering::Relaxed) {
                break;
            }

            let mut header_bytes = [0u8; 64];
            header_bytes.copy_from_slice(&sector[0..64]);

            let hdr = match NeedleHeader::decode(&header_bytes) {
                Ok(h) => h,
                Err(e) => {
                    visitor(ScrubNeedleResult::Bad {
                        offset: scan_offset,
                        key: format!("<corrupt-header@{}>", scan_offset),
                        payload_size: 0,
                        error: format!("{:?}", e),
                    });
                    let j_end = *self.journal_end.lock();
                    if let Ok(Some(tl)) = scan_journal_total_len(&*self.journal, j_end, scan_offset) {
                        if tl > 0 && tl % SECTOR_SIZE as u64 == 0 {
                            scan_offset += tl;
                            continue;
                        }
                    }
                    match self.jump_gap_after(scan_offset) {
                        Some(next) => {
                            scan_offset = next;
                            continue;
                        }
                        None => break,
                    }
                }
            };

            let Some(total_len) = hdr.checked_total_len() else {
                visitor(ScrubNeedleResult::Bad {
                    offset: scan_offset,
                    key: format!("<overflow@{}>", scan_offset),
                    payload_size: hdr.payload_size,
                    error: "needle total_len overflow".to_string(),
                });
                match self.jump_gap_after(scan_offset) {
                    Some(next) => {
                        scan_offset = next;
                        continue;
                    }
                    None => break,
                }
            };
            if scan_offset.checked_add(total_len).is_none_or(|end| end > file_len) {
                visitor(ScrubNeedleResult::Bad {
                    offset: scan_offset,
                    key: format!("<truncated@{}>", scan_offset),
                    payload_size: hdr.payload_size,
                    error: "needle extends past volume end".to_string(),
                });
                match self.jump_gap_after(scan_offset) {
                    Some(next) => {
                        scan_offset = next;
                        continue;
                    }
                    None => break,
                }
            }

            let key_end = 64usize + hdr.key_len as usize;
            let attrs_len = hdr.attrs_len as usize;
            let p_start = key_end + attrs_len;
            let Some(p_end) = (p_start as u64).checked_add(hdr.payload_size) else {
                visitor(ScrubNeedleResult::Bad {
                    offset: scan_offset,
                    key: format!("<overflow@{}>", scan_offset),
                    payload_size: hdr.payload_size,
                    error: "needle payload size overflow".to_string(),
                });
                scan_offset += total_len;
                continue;
            };
            let meta_sectors = p_start.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;

            let mut key_str = if key_end <= SECTOR_SIZE {
                String::from_utf8_lossy(&sector[64..key_end]).to_string()
            } else {
                format!("<offset@{}>", scan_offset)
            };

            let mut crc = 0u32;
            let mut pos = 0u64;
            let mut err: Option<String> = None;
            while pos < total_len && !stop.load(Ordering::Relaxed) {
                let remain = ((total_len - pos) as usize).min(SCAN_BATCH_BYTES);
                let chunk = match window.read_at(scan_offset + pos, remain) {
                    Ok(Some(c)) => c,
                    Ok(None) => {
                        err = Some(format!("short read at offset {}", scan_offset + pos));
                        break;
                    }
                    Err(e) => {
                        err = Some(format!("read error at offset {}: {}", scan_offset + pos, e));
                        break;
                    }
                };
                if pos > 0 || remain > SECTOR_SIZE {
                    let newly_read = if pos == 0 {
                        (remain - SECTOR_SIZE) as u64
                    } else {
                        remain as u64
                    };
                    spent = spent.saturating_add(newly_read);
                    pace_scrub(spent, started, rate_bytes_per_sec, stop);
                }
                if pos == 0 {
                    if remain < meta_sectors {
                        err = Some("metadata exceeds read chunk".to_string());
                        break;
                    }
                    key_str = String::from_utf8_lossy(&chunk[64..key_end]).to_string();
                    if xxh3_64(&chunk[64..key_end]) != hdr.key_hash {
                        err = Some("key hash mismatch".to_string());
                        break;
                    }
                    if attrs_len > 0 && crate::attrs::Attrs::decode(&chunk[key_end..p_start]).is_err() {
                        err = Some("attributes CRC mismatch".to_string());
                        break;
                    }
                }
                let lo = (p_start as u64).max(pos);
                let hi = p_end.min(pos + remain as u64);
                if lo < hi {
                    crc = crc32c::crc32c_append(crc, &chunk[(lo - pos) as usize..(hi - pos) as usize]);
                }
                pos += remain as u64;
            }

            if stop.load(Ordering::Relaxed) && pos < total_len && err.is_none() {
                break;
            }

            if err.is_none() && crc != hdr.payload_crc32c {
                err = Some(format!(
                    "payload CRC32C mismatch: expected {:#010x}, actual {:#010x}",
                    hdr.payload_crc32c, crc
                ));
            }

            match err {
                None => visitor(ScrubNeedleResult::Good {
                    offset: scan_offset,
                    key: key_str,
                    payload_size: hdr.payload_size,
                }),
                Some(error) => visitor(ScrubNeedleResult::Bad {
                    offset: scan_offset,
                    key: key_str,
                    payload_size: hdr.payload_size,
                    error,
                }),
            }

            scan_offset += total_len;
        }

        Ok(())
    }
}

/// Strictly read-only `VolFile` backed by `std::fs::File::open` (#660).
struct ReadOnlyFile(std::fs::File);

impl ReadOnlyFile {
    fn open(path: &Path) -> io::Result<Self> {
        Ok(Self(std::fs::File::open(path)?))
    }
}

impl VolFile for ReadOnlyFile {
    fn write_aligned_at(&self, _offset: u64, _buf: &[u8]) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "read-only inspection"))
    }
    fn read_aligned_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        crate::direct_io::read_exact_at(&self.0, offset, buf)
    }
    fn write_at(&self, _offset: u64, _buf: &[u8]) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "read-only inspection"))
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        crate::direct_io::read_exact_at(&self.0, offset, buf)
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
    fn set_len(&self, _len: u64) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "read-only inspection"))
    }
    fn sync_data(&self) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "read-only inspection"))
    }
    fn make_sparse(&self) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "read-only inspection"))
    }
    fn map(&self) -> io::Result<Option<Mmap>> {
        Ok(None)
    }
}

fn open_journal_read_only(path: &Path) -> io::Result<ReadOnlyFile> {
    ReadOnlyFile::open(path)
}

/// Per-volume summary returned by `inspect_data_dir_read_only` (#660).
#[derive(Debug, Clone, serde::Serialize)]
pub struct VolumeInspection {
    pub volume_id: u32,
    pub dat_path: String,
    pub idx_path: String,
    pub format_version: u32,
    pub size_bytes: u64,
    pub used_bytes: u64,
    pub needle_count: u64,
    pub live_needles: u64,
    pub dead_needles: u64,
    pub live_bytes: u64,
    pub live_payload_bytes: u64,
    pub dead_bytes: u64,
    pub gaps: u64,
    pub journal_exists: bool,
    pub journal_size_bytes: u64,
    pub journal_records: u64,
    pub journal_torn_bytes: u64,
    pub journal_unjournaled_needles: u64,
    pub journal_max_offset: Option<u64>,
    pub journal_state: String,
}

/// Aggregate totals across all inspected volumes (#660).
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct InspectionTotals {
    pub volume_count: u64,
    pub size_bytes: u64,
    pub used_bytes: u64,
    pub needle_count: u64,
    pub live_needles: u64,
    pub dead_needles: u64,
    pub live_bytes: u64,
    pub live_payload_bytes: u64,
    pub dead_bytes: u64,
}

/// Complete read-only inspection report for a data directory (#660).
#[derive(Debug, Clone, serde::Serialize)]
pub struct DataDirInspection {
    pub data_dir: String,
    pub volumes: Vec<VolumeInspection>,
    pub totals: InspectionTotals,
}

fn discover_volume_ids(dir: &Path) -> Result<Vec<u32>, String> {
    let rd = std::fs::read_dir(dir).map_err(|e| format!("cannot read {}: {}", dir.display(), e))?;
    let mut ids = Vec::new();
    for entry in rd {
        let entry = entry.map_err(|e| format!("cannot read {}: {}", dir.display(), e))?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if let Some(id) = name.strip_prefix("volume_").and_then(|s| s.strip_suffix(".dat")).and_then(|s| s.parse::<u32>().ok()) {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn multipart_logical_size_from_bytes(payload: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(payload).ok()?;
    let mut lines = text.lines();
    let header = lines.next()?;
    let version: u32 = header.strip_prefix("AWNMPU")?.parse().ok()?;
    if version == 0 || version > 1 {
        return None;
    }
    lines.next()?.parse::<u64>().ok()
}

fn check_data_dir_lock_read_only(dir: &Path) -> Result<(), String> {
    let lock_path = dir.join(".awanfs.lock");
    match std::fs::File::open(&lock_path) {
        Ok(lock_file) => match lock_file.try_lock_shared() {
            Ok(()) => {
                drop(lock_file);
                Ok(())
            }
            Err(std::fs::TryLockError::WouldBlock) => Err(format!(
                "data directory {} is locked by a running server ({}); stop the server before running inspect-volume",
                dir.display(),
                lock_path.display()
            )),
            Err(std::fs::TryLockError::Error(e)) => {
                Err(format!("cannot check lock {}: {}", lock_path.display(), e))
            }
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("cannot open lock {}: {}", lock_path.display(), e)),
    }
}

/// Inspects every volume and journal in `dir` strictly read-only (`File::open` only, never writes,
/// creates, or truncates), refusing if `.awanfs.lock` is held by a running server (#660).
pub fn inspect_data_dir_read_only(dir: &Path) -> Result<DataDirInspection, String> {
    if !dir.exists() {
        return Err(format!("data directory {} does not exist", dir.display()));
    }
    if !dir.is_dir() {
        return Err(format!("{} is not a directory", dir.display()));
    }
    check_data_dir_lock_read_only(dir)?;

    let ids = discover_volume_ids(dir)?;

    struct NeedleRec {
        vol_idx: usize,
        total_len: u64,
        logical_size: u64,
        is_live: bool,
        counts_toward_payload: bool,
    }
    struct AttrUpdRec {
        group: crate::attrs::AttrGroup,
        created_at_ns: u64,
        vol_offset: u64,
        needle_idx: usize,
    }

    let mut volumes = Vec::with_capacity(ids.len());
    let mut needles: Vec<NeedleRec> = Vec::new();
    let mut unversioned_live: std::collections::HashMap<(u32, String), (usize, u64, u16, u64)> =
        std::collections::HashMap::new();
    let mut version_store = crate::versions::VersionStore::default();
    let mut versioned_keys: std::collections::HashSet<(u32, String)> = std::collections::HashSet::new();
    let mut versioned_needle_idx: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
    let mut pending_updates: std::collections::HashMap<(u32, u64, u64), Vec<AttrUpdRec>> =
        std::collections::HashMap::new();
    let mut updated_keys: std::collections::HashMap<(u32, u64), String> = std::collections::HashMap::new();

    for (vol_idx, &volume_id) in ids.iter().enumerate() {
        let dat_path = dir.join(format!("volume_{:04}.dat", volume_id));
        let idx_path = dir.join(format!("volume_{:04}.idx", volume_id));

        let dat_file = ReadOnlyFile::open(&dat_path)
            .map_err(|e| format!("cannot open {}: {}", dat_path.display(), e))?;
        let size_bytes = dat_file
            .len()
            .map_err(|e| format!("cannot stat {}: {}", dat_path.display(), e))?;
        if size_bytes < SECTOR_SIZE as u64 {
            return Err(format!(
                "{}: file is {} bytes, shorter than the {}-byte superblock",
                dat_path.display(),
                size_bytes,
                SECTOR_SIZE
            ));
        }

        let mut super_buf = AlignedBuffer::new(SECTOR_SIZE);
        dat_file
            .read_aligned_at(0, &mut super_buf)
            .map_err(|e| format!("cannot read superblock of {}: {}", dat_path.display(), e))?;
        let magic = u32::from_le_bytes(super_buf[0..4].try_into().unwrap());
        if magic != SUPERBLOCK_MAGIC {
            return Err(format!(
                "{}: invalid superblock magic {:#010x} (expected {:#010x})",
                dat_path.display(),
                magic,
                SUPERBLOCK_MAGIC
            ));
        }
        let format_version = superblock_format(&super_buf);
        if format_version > FORMAT_VERSION {
            return Err(format!(
                "{}: {}",
                dat_path.display(),
                VolumeError::UnsupportedFormat {
                    found: format_version,
                    supported: FORMAT_VERSION
                }
            ));
        }
        let stored_vol_id = u32::from_le_bytes(super_buf[4..8].try_into().unwrap());
        if stored_vol_id != volume_id {
            return Err(format!(
                "{}: superblock volume_id mismatch (found {}, expected {})",
                dat_path.display(),
                stored_vol_id,
                volume_id
            ));
        }
        let stored_crc = u32::from_le_bytes(super_buf[16..20].try_into().unwrap());
        let computed_crc = crc32c::crc32c(&super_buf[0..16]);
        if stored_crc != computed_crc {
            return Err(format!(
                "{}: superblock CRC32C mismatch (stored {:#010x}, computed {:#010x})",
                dat_path.display(),
                stored_crc,
                computed_crc
            ));
        }

        let (journal_file, journal_exists, journal_size_bytes, journal_records, journal_torn_bytes, valid_journal_len) =
            match open_journal_read_only(&idx_path) {
                Ok(jf) => {
                    let jlen = jf
                        .len()
                        .map_err(|e| format!("cannot stat {}: {}", idx_path.display(), e))?;
                    let recs = jlen / IDX_RECORD as u64;
                    let torn = jlen % IDX_RECORD as u64;
                    (Some(jf), true, jlen, recs, torn, recs * IDX_RECORD as u64)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => (None, false, 0, 0, 0, 0),
                Err(e) => return Err(format!("cannot open {}: {}", idx_path.display(), e)),
            };

        let mut journaled = Journaled::new(size_bytes.max(MAX_VOLUME_SPAN));
        let max_indexed = match journal_file.as_ref() {
            Some(jf) => scan_journal(jf, valid_journal_len, &mut journaled)
                .map_err(|e| format!("cannot scan {}: {}", idx_path.display(), e))?,
            None => None,
        };

        let mut scan_offset = SECTOR_SIZE as u64;
        let mut last_valid_end = SECTOR_SIZE as u64;
        let mut gaps: u64 = 0;
        let mut needle_count: u64 = 0;
        let mut unjournaled_needles: u64 = 0;
        let mut verified_ignored: u64 = 0;
        let mut window = AlignedScanWindow::new(&dat_file, size_bytes, None);

        while let Some(sector) = window
            .read_at(scan_offset, SECTOR_SIZE)
            .map_err(|e| format!("cannot read {}: {}", dat_path.display(), e))?
        {
            let mut header_bytes = [0u8; 64];
            header_bytes.copy_from_slice(&sector[0..64]);
            let magic = u32::from_le_bytes(header_bytes[0..4].try_into().unwrap());
            let valid_hdr = match (magic == NEEDLE_MAGIC)
                .then(|| NeedleHeader::decode(&header_bytes).ok())
                .flatten()
            {
                Some(hdr)
                    if hdr
                        .checked_total_len()
                        .and_then(|tl| scan_offset.checked_add(tl))
                        .is_some_and(|end| end <= size_bytes) =>
                {
                    let check_payload = !journaled.has(scan_offset);
                    if verify_needle_integrity(&mut window, scan_offset, &hdr, check_payload, &mut verified_ignored)
                        .map_err(|e| format!("cannot verify needle in {}: {}", dat_path.display(), e))?
                    {
                        Some(hdr)
                    } else {
                        None
                    }
                }
                _ => None,
            };

            let Some(hdr) = valid_hdr else {
                let jumped = if let (Some(jf), Some(max_off)) = (journal_file.as_ref(), max_indexed) {
                    if scan_offset < max_off {
                        next_indexed_in_journal(jf, valid_journal_len, scan_offset)
                            .map_err(|e| format!("cannot scan {}: {}", idx_path.display(), e))?
                    } else {
                        None
                    }
                } else {
                    None
                };
                match jumped {
                    Some(next) => {
                        gaps += 1;
                        if next.saturating_sub(scan_offset) > SCAN_BATCH_BYTES as u64 {
                            window.cap_next_refill(SKIP_REFILL_BYTES);
                        }
                        scan_offset = next;
                        continue;
                    }
                    None => break,
                }
            };

            let total_len = hdr.total_len();
            needle_count += 1;
            if !journaled.has(scan_offset) {
                unjournaled_needles += 1;
            }

            let key_end = 64 + hdr.key_len as usize;
            let key = if key_end <= SECTOR_SIZE {
                let s = window
                    .read_at(scan_offset, SECTOR_SIZE)
                    .map_err(|e| format!("cannot read key in {}: {}", dat_path.display(), e))?
                    .ok_or_else(|| format!("{}: unexpected EOF reading key at {}", dat_path.display(), scan_offset))?;
                String::from_utf8_lossy(&s[64..key_end]).to_string()
            } else {
                let need_bytes = key_end.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
                let s = window
                    .read_at(scan_offset, need_bytes)
                    .map_err(|e| format!("cannot read key in {}: {}", dat_path.display(), e))?
                    .ok_or_else(|| format!("{}: unexpected EOF reading key at {}", dat_path.display(), scan_offset))?;
                String::from_utf8_lossy(&s[64..key_end]).to_string()
            };

            let flags = hdr.flags;
            let b = hdr.bucket_id as u32;
            let g = global_offset(volume_id, scan_offset);
            let kh = xxh3_64(key.as_bytes());

            let read_payload = |hdr: &NeedleHeader, off: u64| -> Result<Vec<u8>, String> {
                let len = hdr.payload_size as usize;
                let mut buf = vec![0u8; len];
                if len > 0 {
                    dat_file
                        .read_at(off + hdr.payload_start() as u64, &mut buf)
                        .map_err(|e| format!("cannot read payload in {}: {}", dat_path.display(), e))?;
                }
                Ok(buf)
            };

            let sse_plaintext_size = if hdr.attrs_len > 0
                && flags
                    & (crate::meta_index::FLAG_MULTIPART
                        | crate::meta_index::FLAG_ATTR_UPDATE
                        | crate::meta_index::FLAG_TOMBSTONE
                        | crate::meta_index::FLAG_VERSION_DELETE)
                    == 0
            {
                let a_start = hdr.attrs_start();
                let p_start = hdr.payload_start();
                let need_bytes = p_start.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
                window
                    .read_at(scan_offset, need_bytes)
                    .map_err(|e| format!("cannot read attrs in {}: {}", dat_path.display(), e))?
                    .and_then(|slice| {
                        crate::attrs::Attrs::raw_tag_value(&slice[a_start..p_start], crate::attrs::TAG_SSE)
                            .and_then(crate::sse::SseAttr::plaintext_size_from_raw)
                    })
            } else {
                None
            };

            let logical_size = if flags
                & (crate::meta_index::FLAG_TOMBSTONE
                    | crate::meta_index::FLAG_VERSION_DELETE
                    | crate::meta_index::FLAG_ATTR_UPDATE)
                != 0
            {
                0
            } else if flags & crate::meta_index::FLAG_MULTIPART != 0 {
                let payload = read_payload(&hdr, scan_offset)?;
                if crc32c::crc32c(&payload) == hdr.payload_crc32c {
                    multipart_logical_size_from_bytes(&payload).unwrap_or(hdr.payload_size)
                } else {
                    hdr.payload_size
                }
            } else if let Some(pt) = sse_plaintext_size {
                pt
            } else if flags & crate::meta_index::FLAG_COMPRESSED != 0 {
                if hdr.payload_size as usize >= crate::compress::PREFIX_LEN {
                    let mut prefix = [0u8; crate::compress::PREFIX_LEN];
                    if dat_file
                        .read_at(scan_offset + hdr.payload_start() as u64, &mut prefix)
                        .is_ok()
                    {
                        crate::compress::logical_size(&prefix).unwrap_or(hdr.payload_size)
                    } else {
                        hdr.payload_size
                    }
                } else {
                    hdr.payload_size
                }
            } else {
                hdr.payload_size
            };

            let needle_idx = needles.len();
            needles.push(NeedleRec {
                vol_idx,
                total_len,
                logical_size,
                is_live: false,
                counts_toward_payload: false,
            });

            if flags & crate::meta_index::FLAG_ATTR_UPDATE != 0 {
                if let Ok(payload) = read_payload(&hdr, scan_offset) {
                    if crc32c::crc32c(&payload) == hdr.payload_crc32c {
                        if let Ok((target_vid, upd_attrs)) = crate::attrs::decode_attr_update(&payload) {
                            let mut seen_groups = Vec::new();
                            for (tag, _) in upd_attrs.iter() {
                                let grp = crate::attrs::AttrGroup::from_tag(tag);
                                if !seen_groups.contains(&grp) {
                                    seen_groups.push(grp);
                                }
                            }
                            if !seen_groups.is_empty() {
                                updated_keys.entry((b, kh)).or_insert_with(|| key.clone());
                                let slot = pending_updates.entry((b, kh, target_vid)).or_default();
                                for grp in seen_groups {
                                    slot.push(AttrUpdRec {
                                        group: grp,
                                        created_at_ns: hdr.created_at_ns,
                                        vol_offset: g,
                                        needle_idx,
                                    });
                                }
                            }
                        }
                    }
                }
            } else if flags & (crate::meta_index::FLAG_VERSIONED | crate::meta_index::FLAG_VERSION_DELETE) != 0
                || version_store.has(b, &key)
            {
                if !version_store.has(b, &key) {
                    let before = unversioned_live.remove(&(b, key.clone())).map(|(prev_idx, prev_g, prev_flags, prev_created_ns)| {
                        needles[prev_idx].is_live = false;
                        needles[prev_idx].counts_toward_payload = false;
                        versioned_needle_idx.insert(prev_g, prev_idx);
                        let prev_sz = needles[prev_idx].logical_size;
                        crate::versions::Version {
                            ts: 0,
                            modified: (prev_created_ns / 1_000_000).saturating_mul(1_000_000),
                            null: true,
                            marker: false,
                            vol_offset: prev_g,
                            size: prev_sz,
                            etag_hi: 0,
                            etag_lo: 0,
                            part_count: 0,
                            flags: prev_flags,
                        }
                    });
                    version_store.start(b, &key, before);
                }
                versioned_keys.insert((b, key.clone()));
                versioned_needle_idx.insert(g, needle_idx);

                let null = flags & crate::meta_index::FLAG_NULL_ID != 0 || flags & crate::meta_index::FLAG_VERSIONED == 0;
                let before_history = flags & (crate::meta_index::FLAG_VERSIONED | crate::meta_index::FLAG_VERSION_DELETE) == 0;
                let ts = if before_history { 0 } else { hdr.created_at_ns };
                let modified = if before_history {
                    (hdr.created_at_ns / 1_000_000).saturating_mul(1_000_000)
                } else {
                    hdr.created_at_ns
                };

                if before_history && flags & crate::meta_index::FLAG_TOMBSTONE != 0 {
                    pending_updates.remove(&(b, kh, 0));
                    version_store.apply(b, &key, crate::versions::Event::Remove(0));
                } else if flags & crate::meta_index::FLAG_VERSION_DELETE != 0 {
                    if let Ok(p) = read_payload(&hdr, scan_offset) {
                        if p.len() == 8 {
                            let del_id = u64::from_le_bytes(p[..8].try_into().unwrap());
                            pending_updates.remove(&(b, kh, del_id));
                            version_store.apply(b, &key, crate::versions::Event::Remove(del_id));
                        }
                    }
                } else if flags & crate::meta_index::FLAG_TOMBSTONE != 0 {
                    if null {
                        if let Some(list) = pending_updates.get_mut(&(b, kh, 0)) {
                            list.retain(|u| u.created_at_ns > hdr.created_at_ns);
                        }
                    }
                    version_store.apply(
                        b,
                        &key,
                        crate::versions::Event::Put(crate::versions::Version {
                            ts,
                            modified,
                            null,
                            marker: true,
                            vol_offset: g,
                            size: 0,
                            etag_hi: 0,
                            etag_lo: 0,
                            part_count: 0,
                            flags,
                        }),
                    );
                } else {
                    if before_history || null {
                        if let Some(list) = pending_updates.get_mut(&(b, kh, 0)) {
                            list.retain(|u| u.created_at_ns > hdr.created_at_ns);
                        }
                    }
                    version_store.apply(
                        b,
                        &key,
                        crate::versions::Event::Put(crate::versions::Version {
                            ts,
                            modified,
                            null,
                            marker: false,
                            vol_offset: g,
                            size: logical_size,
                            etag_hi: hdr.etag_hi,
                            etag_lo: hdr.etag_lo,
                            part_count: 0,
                            flags,
                        }),
                    );
                }
                version_store.tidy(b, &key);
            } else if flags & crate::meta_index::FLAG_TOMBSTONE != 0 {
                pending_updates.remove(&(b, kh, 0));
                if let Some((prev_idx, _, _, _)) = unversioned_live.remove(&(b, key.clone())) {
                    needles[prev_idx].is_live = false;
                    needles[prev_idx].counts_toward_payload = false;
                }
            } else {
                if let Some(list) = pending_updates.get_mut(&(b, kh, 0)) {
                    list.retain(|u| u.created_at_ns > hdr.created_at_ns);
                }
                if let Some((prev_idx, _, _, _)) =
                    unversioned_live.insert((b, key.clone()), (needle_idx, g, flags, hdr.created_at_ns))
                {
                    needles[prev_idx].is_live = false;
                    needles[prev_idx].counts_toward_payload = false;
                }
                needles[needle_idx].is_live = true;
                needles[needle_idx].counts_toward_payload = true;
            }

            if journaled.has(scan_offset) && total_len > SCAN_BATCH_BYTES as u64 {
                window.cap_next_refill(SKIP_REFILL_BYTES);
            }
            last_valid_end = scan_offset + total_len;
            scan_offset += total_len;
        }

        let journal_state = if !journal_exists {
            "missing".to_string()
        } else if journal_torn_bytes > 0 {
            "torn".to_string()
        } else if unjournaled_needles > 0 {
            "behind".to_string()
        } else if journal_records == 0 && needle_count == 0 {
            "empty".to_string()
        } else {
            "clean".to_string()
        };

        volumes.push(VolumeInspection {
            volume_id,
            dat_path: dat_path.display().to_string(),
            idx_path: idx_path.display().to_string(),
            format_version,
            size_bytes,
            used_bytes: last_valid_end,
            needle_count,
            live_needles: 0,
            dead_needles: 0,
            live_bytes: 0,
            live_payload_bytes: 0,
            dead_bytes: 0,
            gaps,
            journal_exists,
            journal_size_bytes,
            journal_records,
            journal_torn_bytes,
            journal_unjournaled_needles: unjournaled_needles,
            journal_max_offset: max_indexed,
            journal_state,
        });
    }

    for (b, key) in &versioned_keys {
        if let Some(list) = version_store.versions(*b, key) {
            for v in list {
                if let Some(&idx) = versioned_needle_idx.get(&v.vol_offset) {
                    needles[idx].is_live = true;
                }
            }
        }
        if let Some(cur) = version_store.current(*b, key) {
            if !cur.marker {
                if let Some(&idx) = versioned_needle_idx.get(&cur.vol_offset) {
                    needles[idx].counts_toward_payload = true;
                }
            }
        }
    }

    for ((b_id, kh, target_vid), mut updates) in pending_updates {
        let Some(key) = updated_keys.get(&(b_id, kh)) else {
            continue;
        };
        let target_base_ns = if version_store.has(b_id, key) {
            version_store.versions(b_id, key).and_then(|list| {
                list.iter().find_map(|v| {
                    if !v.marker && v.id() == target_vid {
                        Some(v.ts)
                    } else {
                        None
                    }
                })
            })
        } else if target_vid == 0 {
            unversioned_live.get(&(b_id, key.clone())).map(|&(_, _, _, created_ns)| created_ns)
        } else {
            None
        };
        let Some(base_ns) = target_base_ns else {
            continue;
        };
        updates.sort_by_key(|a| (a.created_at_ns, a.vol_offset));
        let mut latest_per_group: std::collections::HashMap<crate::attrs::AttrGroup, usize> =
            std::collections::HashMap::new();
        for u in updates {
            if u.created_at_ns > base_ns {
                latest_per_group.insert(u.group, u.needle_idx);
            }
        }
        for idx in latest_per_group.into_values() {
            needles[idx].is_live = true;
        }
    }

    for n in &needles {
        let vol = &mut volumes[n.vol_idx];
        if n.is_live {
            vol.live_needles += 1;
            vol.live_bytes += n.total_len;
            if n.counts_toward_payload {
                vol.live_payload_bytes += n.logical_size;
            }
        } else {
            vol.dead_needles += 1;
            vol.dead_bytes += n.total_len;
        }
    }

    let mut totals = InspectionTotals {
        volume_count: volumes.len() as u64,
        ..Default::default()
    };
    for v in &volumes {
        totals.size_bytes += v.size_bytes;
        totals.used_bytes += v.used_bytes;
        totals.needle_count += v.needle_count;
        totals.live_needles += v.live_needles;
        totals.dead_needles += v.dead_needles;
        totals.live_bytes += v.live_bytes;
        totals.live_payload_bytes += v.live_payload_bytes;
        totals.dead_bytes += v.dead_bytes;
    }

    Ok(DataDirInspection {
        data_dir: dir.display().to_string(),
        volumes,
        totals,
    })
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn proof_global_split_offset_roundtrip() {
        let volume_id: u32 = kani::any();
        let offset: u64 = kani::any();
        // volume_id is 1-based and fits in the upper 24 bits (64 - VOLUME_SHIFT = 24).
        kani::assume(volume_id >= 1 && volume_id <= (1u32 << (64 - VOLUME_SHIFT)));
        kani::assume(offset < (1u64 << VOLUME_SHIFT));

        let g = global_offset(volume_id, offset);
        let (vol_back, off_back) = split_offset(g);
        assert_eq!(vol_back, volume_id);
        assert_eq!(off_back, offset);
    }
}
