//! Seeded operation generator and delta-debugging shrinker for volume simulation (#213, #289).
//!
//! Pure deterministic Rust with no I/O: turns a `u64` seed into a sequence of [`SimOperation`]
//! values using [`crate::sim::SimRng`], and shrinks any failing sequence to a 1-minimal witness.

use std::collections::BTreeSet;

use crate::sim::{CrashMode, FaultPoint, SimFault, SimOp, SimRng};

/// Maximum number of distinct keys (`0..KEY_SPACE`) generated in a run so operations revisit keys.
const KEY_SPACE: u64 = 8;

/// Maximum gap of non-crash operations before a `Crash` is forced ("at least one per 50").
const MAX_OPS_WITHOUT_CRASH: usize = 49;

/// Maximum gap of storage ops before a `Crash` is forced in end-to-end simulation.
const MAX_STORAGE_OPS_WITHOUT_CRASH: usize = 35;

/// Extended storage operation for end-to-end `VolumeManager<SimFs>` simulation (#213).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StorageOp {
    Basic(SimOperation),
    Copy { src_key: u8, dst_key: u8 },
    StreamStart { stream_id: u32, key: u8, len: u32, fill: u64 },
    StreamFinish { stream_id: u32 },
    StreamAbort { stream_id: u32 },
    MultipartPut { key: u8, parts: Vec<(u32, u64)>, fill: u64 },
    Compact { seal_if_single: bool },
    VerifyRead { key: u8 },
    ProbeJournalReadFault { fault: SimFault },
}

/// Deterministic volume span for a simulation seed: mixes small rollover-heavy spans with
/// multi-chunk (>1 MiB `STREAM_CHUNK`) spans.
pub fn storage_max_span(seed: u64) -> u64 {
    if seed.is_multiple_of(4) {
        2 * 1024 * 1024
    } else {
        128 * 1024
    }
}

/// Which file of a simulated volume a fault is armed on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimFileKind {
    Data,
    Journal,
}

/// One step in a deterministic volume simulation run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimOperation {
    /// Write `len` bytes, generated from `fill`, to `key` (a needle on the active volume).
    Put { key: u8, len: u32, fill: u64 },
    /// Delete `key` (a tombstone needle).
    Delete { key: u8 },
    /// Sync the volume and its journal.
    Sync,
    /// Arm one fault on the next call of an operation of the data file or the journal.
    Fault { file: SimFileKind, op: crate::sim::SimOp, fault: crate::sim::SimFault },
    /// Crash: unsynced writes are dropped or a seeded prefix lands (`crate::sim::CrashMode`),
    /// then the volume is reopened and recovered.
    Crash { mode: crate::sim::CrashMode },
}

fn random_put_len(rng: &mut SimRng) -> u32 {
    match rng.below(10) {
        // Exact 4096-byte sector multiples up to 64 KiB.
        0..=1 => ((rng.below(16) + 1) * 4096) as u32,
        // Exact 512-byte sector multiples up to 64 KiB.
        2..=3 => ((rng.below(128) + 1) * 512) as u32,
        // Small payloads (`1..=512`), covering tiny/unaligned writes.
        4..=5 => (rng.below(512) + 1) as u32,
        // Medium payloads (`1..=8192`), crossing 1-2 sector boundaries.
        6..=7 => (rng.below(8192) + 1) as u32,
        // Full `1..=65536` spread.
        _ => (rng.below(65536) + 1) as u32,
    }
}

fn random_crash_mode(rng: &mut SimRng) -> CrashMode {
    if rng.below(2) == 0 {
        CrashMode::DropUnsynced
    } else {
        CrashMode::SeededPrefix
    }
}

fn random_fault(rng: &mut SimRng) -> SimOperation {
    let file = if rng.below(2) == 0 {
        SimFileKind::Data
    } else {
        SimFileKind::Journal
    };
    let op = match rng.below(4) {
        0 => SimOp::Write,
        1 => SimOp::Read,
        2 => SimOp::SetLen,
        _ => SimOp::Sync,
    };
    let fault = if rng.below(2) == 0 {
        SimFault::Eio
    } else {
        SimFault::NoSpace
    };
    SimOperation::Fault { file, op, fault }
}

/// Deterministically generates `len` storage operations from `seed`.
pub fn generate(seed: u64, len: usize) -> Vec<SimOperation> {
    let mut rng = SimRng::new(seed);
    let mut ops = Vec::with_capacity(len);
    let mut since_crash = 0usize;

    for _ in 0..len {
        if since_crash >= MAX_OPS_WITHOUT_CRASH {
            ops.push(SimOperation::Crash { mode: random_crash_mode(&mut rng) });
            since_crash = 0;
            continue;
        }
        let op = match rng.below(100) {
            0..=49 => {
                since_crash += 1;
                SimOperation::Put {
                    key: rng.below(KEY_SPACE) as u8,
                    len: random_put_len(&mut rng),
                    fill: rng.next_u64(),
                }
            }
            50..=64 => {
                since_crash += 1;
                SimOperation::Delete { key: rng.below(KEY_SPACE) as u8 }
            }
            65..=79 => {
                since_crash += 1;
                SimOperation::Sync
            }
            80..=89 => {
                since_crash += 1;
                random_fault(&mut rng)
            }
            _ => {
                since_crash = 0;
                SimOperation::Crash { mode: random_crash_mode(&mut rng) }
            }
        };
        ops.push(op);
    }

    ops
}

fn remove_chunks(cur: &mut Vec<SimOperation>, still_fails: &mut impl FnMut(&[SimOperation]) -> bool) {
    let mut chunk_size = cur.len() / 2;
    while chunk_size >= 2 && cur.len() > 2 {
        let mut start = 0;
        while start < cur.len() {
            let end = (start + chunk_size).min(cur.len());
            if end - start < 2 || (start == 0 && end == cur.len()) {
                break;
            }
            let mut candidate = Vec::with_capacity(cur.len() - (end - start));
            candidate.extend_from_slice(&cur[..start]);
            candidate.extend_from_slice(&cur[end..]);
            if still_fails(&candidate) {
                *cur = candidate;
            } else {
                start = end;
            }
        }
        if chunk_size == 2 {
            break;
        }
        chunk_size = (chunk_size / 2).max(2);
    }
}

fn remove_single_ops(cur: &mut Vec<SimOperation>, still_fails: &mut impl FnMut(&[SimOperation]) -> bool) -> bool {
    let mut any_removed = false;
    loop {
        let mut removed_in_pass = false;
        let mut i = 0;
        while i < cur.len() {
            if cur.len() <= 1 {
                // `still_fails(&[])` was already checked at entry to `shrink`.
                break;
            }
            let mut candidate = Vec::with_capacity(cur.len() - 1);
            candidate.extend_from_slice(&cur[..i]);
            candidate.extend_from_slice(&cur[i + 1..]);
            if still_fails(&candidate) {
                *cur = candidate;
                removed_in_pass = true;
                any_removed = true;
            } else {
                i += 1;
            }
        }
        if !removed_in_pass {
            break;
        }
    }
    any_removed
}

fn shrink_put_len(
    cur: &mut [SimOperation],
    idx: usize,
    key: u8,
    orig_len: u32,
    fill: u64,
    still_fails: &mut impl FnMut(&[SimOperation]) -> bool,
) -> u32 {
    if orig_len == 0 {
        return 0;
    }
    cur[idx] = SimOperation::Put { key, len: 0, fill };
    if still_fails(cur) {
        return 0;
    }
    let mut lo = 1u32;
    let mut hi = orig_len;
    let mut best = orig_len;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        cur[idx] = SimOperation::Put { key, len: mid, fill };
        if still_fails(cur) {
            best = mid;
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    cur[idx] = SimOperation::Put { key, len: best, fill };
    best
}

fn simplify_puts(cur: &mut [SimOperation], still_fails: &mut impl FnMut(&[SimOperation]) -> bool) -> bool {
    let mut changed = false;
    for idx in 0..cur.len() {
        let SimOperation::Put { key, len: orig_len, fill: orig_fill } = cur[idx] else {
            continue;
        };
        let mut cur_len = shrink_put_len(cur, idx, key, orig_len, orig_fill, still_fails);
        if cur_len != orig_len {
            changed = true;
        }
        if orig_fill != 0 {
            cur[idx] = SimOperation::Put { key, len: cur_len, fill: 0 };
            if still_fails(cur) {
                changed = true;
                if cur_len > 0 {
                    let after_fill = shrink_put_len(cur, idx, key, cur_len, 0, still_fails);
                    if after_fill != cur_len {
                        cur_len = after_fill;
                    }
                }
            } else {
                cur[idx] = SimOperation::Put { key, len: cur_len, fill: orig_fill };
            }
        }
    }
    changed
}

/// Shrinks `ops` via delta debugging and `Put` simplification to a 1-minimal sequence
/// for which `still_fails` remains `true`.
pub fn shrink(ops: &[SimOperation], mut still_fails: impl FnMut(&[SimOperation]) -> bool) -> Vec<SimOperation> {
    if ops.is_empty() || still_fails(&[]) {
        return Vec::new();
    }
    let mut cur = ops.to_vec();
    remove_chunks(&mut cur, &mut still_fails);
    remove_single_ops(&mut cur, &mut still_fails);
    loop {
        if !simplify_puts(&mut cur, &mut still_fails) {
            break;
        }
        if !remove_single_ops(&mut cur, &mut still_fails) {
            break;
        }
    }
    cur
}

fn storage_stream_len(seed: u64, rng: &mut SimRng) -> u32 {
    if seed.is_multiple_of(4) && rng.below(4) == 0 {
        (1 << 20) + 4096
    } else {
        random_put_len(rng)
    }
}

/// Deterministically generates `len` storage operations from `seed` covering buffered PUTs,
/// overwrites, deletes, copies, streamed PUTs (including multi-chunk >1 MiB), multipart objects,
/// online compaction, I/O faults, and crashes.
pub fn generate_storage(seed: u64, len: usize) -> Vec<StorageOp> {
    let mut rng = SimRng::new(seed ^ 0x517C_C1B7_2722_0A95);
    let mut ops = Vec::with_capacity(len);
    let mut since_crash = 0usize;
    let mut open_streams: Vec<(u32, u8)> = Vec::new();
    let mut next_stream_id = 1u32;

    for idx in 0..len {
        let force_crash = since_crash >= MAX_STORAGE_OPS_WITHOUT_CRASH || idx + 1 == len;
        if force_crash {
            ops.push(StorageOp::Basic(SimOperation::Crash { mode: random_crash_mode(&mut rng) }));
            open_streams.clear();
            since_crash = 0;
            continue;
        }

        let roll = rng.below(100);
        let op = match roll {
            // Put / overwrite (32%), biasing toward open stream keys to exercise relocation.
            0..=31 => {
                since_crash += 1;
                let key = if !open_streams.is_empty() && rng.below(2) == 0 {
                    let i = rng.below(open_streams.len() as u64) as usize;
                    open_streams[i].1
                } else {
                    rng.below(KEY_SPACE) as u8
                };
                StorageOp::Basic(SimOperation::Put {
                    key,
                    len: random_put_len(&mut rng),
                    fill: rng.next_u64(),
                })
            }
            // Delete (9%), biasing toward open stream keys as well.
            32..=40 => {
                since_crash += 1;
                let key = if !open_streams.is_empty() && rng.below(2) == 0 {
                    let i = rng.below(open_streams.len() as u64) as usize;
                    open_streams[i].1
                } else {
                    rng.below(KEY_SPACE) as u8
                };
                StorageOp::Basic(SimOperation::Delete { key })
            }
            // CopyObject (6%).
            41..=46 => {
                since_crash += 1;
                StorageOp::Copy {
                    src_key: rng.below(KEY_SPACE) as u8,
                    dst_key: rng.below(KEY_SPACE) as u8,
                }
            }
            // StreamStart (9%).
            47..=55 => {
                since_crash += 1;
                let key = rng.below(KEY_SPACE) as u8;
                let id = next_stream_id;
                next_stream_id = next_stream_id.wrapping_add(1);
                open_streams.push((id, key));
                StorageOp::StreamStart {
                    stream_id: id,
                    key,
                    len: storage_stream_len(seed, &mut rng),
                    fill: rng.next_u64(),
                }
            }
            // StreamFinish (8%) or fallback Put if no stream is open.
            56..=63 => {
                since_crash += 1;
                if open_streams.is_empty() {
                    StorageOp::Basic(SimOperation::Put {
                        key: rng.below(KEY_SPACE) as u8,
                        len: random_put_len(&mut rng),
                        fill: rng.next_u64(),
                    })
                } else {
                    let i = rng.below(open_streams.len() as u64) as usize;
                    let (id, _) = open_streams.remove(i);
                    StorageOp::StreamFinish { stream_id: id }
                }
            }
            // StreamAbort (2%) or fallback VerifyRead.
            64..=65 => {
                since_crash += 1;
                if !open_streams.is_empty() {
                    let i = rng.below(open_streams.len() as u64) as usize;
                    let (id, _) = open_streams.remove(i);
                    StorageOp::StreamAbort { stream_id: id }
                } else {
                    StorageOp::VerifyRead { key: rng.below(KEY_SPACE) as u8 }
                }
            }
            // MultipartPut (5%).
            66..=70 => {
                since_crash += 1;
                let part_count = (rng.below(3) + 1) as usize;
                let mut parts = Vec::with_capacity(part_count);
                for _ in 0..part_count {
                    let plen = (rng.below(4096) + 1) as u32;
                    parts.push((plen, rng.next_u64()));
                }
                StorageOp::MultipartPut {
                    key: rng.below(KEY_SPACE) as u8,
                    parts,
                    fill: rng.next_u64(),
                }
            }
            // Compact (6%).
            71..=76 => {
                since_crash += 1;
                StorageOp::Compact { seal_if_single: rng.below(3) == 0 }
            }
            // VerifyRead (3%).
            77..=79 => {
                since_crash += 1;
                StorageOp::VerifyRead { key: rng.below(KEY_SPACE) as u8 }
            }
            // Sync (10%).
            80..=89 => {
                since_crash += 1;
                StorageOp::Basic(SimOperation::Sync)
            }
            // Fault (7%) including ProbeJournalReadFault.
            90..=96 => {
                since_crash += 1;
                match random_fault(&mut rng) {
                    SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::Read, fault } => {
                        StorageOp::ProbeJournalReadFault { fault }
                    }
                    other => StorageOp::Basic(other),
                }
            }
            // Crash (3%).
            _ => {
                open_streams.clear();
                since_crash = 0;
                StorageOp::Basic(SimOperation::Crash { mode: random_crash_mode(&mut rng) })
            }
        };
        ops.push(op);
    }

    ops
}

/// Delta-debugging shrinker over arbitrary op slices to produce a 1-minimal witness.
fn shrink_slice<T: Clone>(ops: &[T], mut still_fails: impl FnMut(&[T]) -> bool) -> Vec<T> {
    if ops.is_empty() || still_fails(&[]) {
        return Vec::new();
    }
    let mut cur = ops.to_vec();
    let mut chunk_size = cur.len() / 2;
    while chunk_size >= 2 && cur.len() > 2 {
        let mut start = 0;
        while start < cur.len() {
            let end = (start + chunk_size).min(cur.len());
            if end - start < 2 || (start == 0 && end == cur.len()) {
                break;
            }
            let mut candidate = Vec::with_capacity(cur.len() - (end - start));
            candidate.extend_from_slice(&cur[..start]);
            candidate.extend_from_slice(&cur[end..]);
            if still_fails(&candidate) {
                cur = candidate;
            } else {
                start = end;
            }
        }
        if chunk_size == 2 {
            break;
        }
        chunk_size = (chunk_size / 2).max(2);
    }

    loop {
        let mut removed = false;
        let mut i = 0;
        while i < cur.len() {
            if cur.len() <= 1 {
                break;
            }
            let mut candidate = Vec::with_capacity(cur.len() - 1);
            candidate.extend_from_slice(&cur[..i]);
            candidate.extend_from_slice(&cur[i + 1..]);
            if still_fails(&candidate) {
                cur = candidate;
                removed = true;
            } else {
                i += 1;
            }
        }
        if !removed {
            break;
        }
    }
    cur
}

/// Delta-debugging shrinker over [`StorageOp`] sequences to produce a minimal failing trace.
pub fn shrink_storage(ops: &[StorageOp], still_fails: impl FnMut(&[StorageOp]) -> bool) -> Vec<StorageOp> {
    shrink_slice(ops, still_fails)
}

/// Key space size for joint `VolumeManager<SimFs>` + `MetaStore<SimFs>` simulation (#408).
pub const JOINT_KEY_SPACE: u8 = 80;
/// Maximum operations without a forced crash in [`generate_joint`].
const MAX_JOINT_OPS_WITHOUT_CRASH: usize = 20;

/// Which file role of a joint simulation run a fault is armed on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JointFileKind {
    Data,
    Journal,
    Segment,
    Manifest,
}

/// One step in the joint deterministic `VolumeManager<SimFs>` + `MetaStore<SimFs>` simulation (#408).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JointOp {
    Put { key: u8, len: u32, fill: u64 },
    Delete { key: u8 },
    Sync,
    FlushMeta,
    CompactMeta { all: bool },
    CompactVolume { seal_if_single: bool },
    VerifyLookup { key: u8 },
    Fault { file: JointFileKind, op: SimOp, fault: SimFault },
    ProbeReadFault { file: JointFileKind, fault: SimFault },
    Crash { mode: CrashMode },
}

fn joint_put_len(rng: &mut SimRng) -> u32 {
    match rng.below(6) {
        0 => 0,
        1..=2 => ((rng.below(4) + 1) * 4096) as u32,
        3 => (rng.below(1024) + 1) as u32,
        _ => (rng.below(12288) + 1) as u32,
    }
}

fn random_joint_fault(rng: &mut SimRng) -> JointOp {
    let file = match rng.below(4) {
        0 => JointFileKind::Data,
        1 => JointFileKind::Journal,
        2 => JointFileKind::Segment,
        _ => JointFileKind::Manifest,
    };
    let op = match rng.below(4) {
        0 => SimOp::Write,
        1 => SimOp::Read,
        2 => SimOp::SetLen,
        _ => SimOp::Sync,
    };
    let fault = if rng.below(2) == 0 {
        SimFault::Eio
    } else {
        SimFault::NoSpace
    };
    JointOp::Fault { file, op, fault }
}

/// Deterministically generates `len` operations for joint `VolumeManager<SimFs>` +
/// `MetaStore<SimFs>` crash/fault simulation (#408).
pub fn generate_joint(seed: u64, len: usize) -> Vec<JointOp> {
    let mut rng = SimRng::new(seed ^ 0x408A_19E5_77B3_D201);
    let mut ops = Vec::with_capacity(len);
    let mut since_crash = 0usize;

    for idx in 0..len {
        if since_crash >= MAX_JOINT_OPS_WITHOUT_CRASH || idx + 1 == len {
            ops.push(JointOp::Crash {
                mode: random_crash_mode(&mut rng),
            });
            since_crash = 0;
            continue;
        }

        let op = match rng.below(100) {
            0..=33 => {
                since_crash += 1;
                JointOp::Put {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                    len: joint_put_len(&mut rng),
                    fill: rng.next_u64(),
                }
            }
            34..=42 => {
                since_crash += 1;
                JointOp::Delete {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                }
            }
            43..=51 => {
                since_crash += 1;
                JointOp::Sync
            }
            52..=66 => {
                since_crash += 1;
                JointOp::FlushMeta
            }
            67..=76 => {
                since_crash += 1;
                JointOp::CompactMeta {
                    all: rng.below(3) == 0,
                }
            }
            77..=81 => {
                since_crash += 1;
                JointOp::CompactVolume {
                    seal_if_single: rng.below(3) == 0,
                }
            }
            82..=86 => {
                since_crash += 1;
                JointOp::VerifyLookup {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                }
            }
            87..=94 => {
                since_crash += 1;
                let f = random_joint_fault(&mut rng);
                match f {
                    JointOp::Fault {
                        file: file @ (JointFileKind::Journal | JointFileKind::Segment | JointFileKind::Manifest),
                        op: SimOp::Read,
                        fault,
                    } if rng.below(2) == 0 => JointOp::ProbeReadFault { file, fault },
                    other => other,
                }
            }
            95..=96 => {
                since_crash += 1;
                let file = match rng.below(3) {
                    0 => JointFileKind::Journal,
                    1 => JointFileKind::Segment,
                    _ => JointFileKind::Manifest,
                };
                let fault = if rng.below(2) == 0 {
                    SimFault::Eio
                } else {
                    SimFault::NoSpace
                };
                JointOp::ProbeReadFault { file, fault }
            }
            _ => {
                since_crash = 0;
                JointOp::Crash {
                    mode: random_crash_mode(&mut rng),
                }
            }
        };
        ops.push(op);
    }

    ops
}

/// Delta-debugging shrinker over [`JointOp`] sequences to produce a minimal failing trace.
pub fn shrink_joint(ops: &[JointOp], still_fails: impl FnMut(&[JointOp]) -> bool) -> Vec<JointOp> {
    shrink_slice(ops, still_fails)
}

/// Simulation generation mode for 80% guided / 20% unguided scheduling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimMode {
    Guided,
    Unguided,
}

/// Deterministic 80% guided / 20% unguided routing (`idx % 5 == 0` -> Unguided, else Guided).
pub const fn sim_mode_for_index(idx: u64) -> SimMode {
    if idx.is_multiple_of(5) {
        SimMode::Unguided
    } else {
        SimMode::Guided
    }
}

/// Randomized span for the 20% unguided storage simulation without fixed seed modulo cadence.
pub fn unguided_span(seed: u64) -> u64 {
    let mut rng = SimRng::new(seed ^ 0xA5A5_1111_2222_3333);
    const SPANS: [u64; 8] = [
        48 * 1024,
        64 * 1024,
        96 * 1024,
        128 * 1024,
        256 * 1024,
        512 * 1024,
        2 * 1024 * 1024,
        4 * 1024 * 1024,
    ];
    SPANS[rng.below(SPANS.len() as u64) as usize]
}

/// Randomized span for the 20% unguided joint simulation.
pub fn joint_unguided_span(seed: u64) -> u64 {
    let mut rng = SimRng::new(seed ^ 0xC3C3_9999_4444_7777);
    const SPANS: [u64; 7] = [
        48 * 1024,
        64 * 1024,
        96 * 1024,
        128 * 1024,
        256 * 1024,
        512 * 1024,
        2 * 1024 * 1024,
    ];
    SPANS[rng.below(SPANS.len() as u64) as usize]
}

fn random_storage_op_uniform(rng: &mut SimRng, key_subset: u64, next_stream_id: &mut u32) -> StorageOp {
    match rng.below(10) {
        0..=1 => StorageOp::Basic(SimOperation::Put {
            key: rng.below(key_subset) as u8,
            len: random_put_len(rng),
            fill: rng.next_u64(),
        }),
        2 => StorageOp::Basic(SimOperation::Delete {
            key: rng.below(key_subset) as u8,
        }),
        3 => StorageOp::Copy {
            src_key: rng.below(key_subset) as u8,
            dst_key: rng.below(key_subset) as u8,
        },
        4 => {
            let id = *next_stream_id;
            *next_stream_id = next_stream_id.wrapping_add(1).max(1);
            let len = if rng.below(6) == 0 {
                (1 << 20) + ((rng.below(16) + 1) * 4096) as u32
            } else {
                random_put_len(rng)
            };
            StorageOp::StreamStart {
                stream_id: id,
                key: rng.below(key_subset) as u8,
                len,
                fill: rng.next_u64(),
            }
        }
        5 => {
            let id = if *next_stream_id > 1 && rng.below(2) == 0 {
                (rng.below((*next_stream_id - 1) as u64) + 1) as u32
            } else {
                rng.below(16) as u32 + 1
            };
            if rng.below(2) == 0 {
                StorageOp::StreamFinish { stream_id: id }
            } else {
                StorageOp::StreamAbort { stream_id: id }
            }
        }
        6 => {
            let part_count = (rng.below(4) + 1) as usize;
            let mut parts = Vec::with_capacity(part_count);
            for _ in 0..part_count {
                parts.push(((rng.below(8192) + 1) as u32, rng.next_u64()));
            }
            StorageOp::MultipartPut {
                key: rng.below(key_subset) as u8,
                parts,
                fill: rng.next_u64(),
            }
        }
        7 => StorageOp::Compact {
            seal_if_single: rng.below(2) == 0,
        },
        8 => match rng.below(3) {
            0 => StorageOp::Basic(SimOperation::Sync),
            1 => StorageOp::VerifyRead {
                key: rng.below(key_subset) as u8,
            },
            _ => StorageOp::Basic(SimOperation::Crash {
                mode: random_crash_mode(rng),
            }),
        },
        _ => match random_fault(rng) {
            SimOperation::Fault {
                file: SimFileKind::Journal,
                op: SimOp::Read,
                fault,
            } if rng.below(2) == 0 => StorageOp::ProbeJournalReadFault { fault },
            other => StorageOp::Basic(other),
        },
    }
}

/// Pure unguided storage generator: uniform operator sampling, randomized per-seed key subset,
/// no stream-key overwrite bias and no forced crash cadence.
pub fn generate_storage_unguided(seed: u64, len: usize) -> Vec<StorageOp> {
    let mut rng = SimRng::new(seed ^ 0xD1CE_CAFE_BEEF_1234);
    let key_subset = rng.below(12) + 4;
    let mut ops = Vec::with_capacity(len);
    let mut next_stream_id = (rng.below(32) as u32) + 1;
    for _ in 0..len {
        ops.push(random_storage_op_uniform(&mut rng, key_subset, &mut next_stream_id));
    }
    ops
}

fn random_joint_op_uniform(rng: &mut SimRng, key_subset: u64) -> JointOp {
    match rng.below(10) {
        0 => JointOp::Put {
            key: rng.below(key_subset) as u8,
            len: joint_put_len(rng),
            fill: rng.next_u64(),
        },
        1 => JointOp::Delete {
            key: rng.below(key_subset) as u8,
        },
        2 => JointOp::Sync,
        3 => JointOp::FlushMeta,
        4 => JointOp::CompactMeta {
            all: rng.below(2) == 0,
        },
        5 => JointOp::CompactVolume {
            seal_if_single: rng.below(2) == 0,
        },
        6 => JointOp::VerifyLookup {
            key: rng.below(key_subset) as u8,
        },
        7 => random_joint_fault(rng),
        8 => {
            let file = match rng.below(4) {
                0 => JointFileKind::Data,
                1 => JointFileKind::Journal,
                2 => JointFileKind::Segment,
                _ => JointFileKind::Manifest,
            };
            let fault = if rng.below(2) == 0 {
                SimFault::Eio
            } else {
                SimFault::NoSpace
            };
            JointOp::ProbeReadFault { file, fault }
        }
        _ => JointOp::Crash {
            mode: random_crash_mode(rng),
        },
    }
}

/// Pure unguided joint generator: uniform operator sampling, randomized key subset, and no
/// forced crash cadence.
pub fn generate_joint_unguided(seed: u64, len: usize) -> Vec<JointOp> {
    let mut rng = SimRng::new(seed ^ 0x7711_5533_99AA_F00D);
    let key_subset = rng.below((JOINT_KEY_SPACE as u64).saturating_sub(4).max(1)) + 4;
    let mut ops = Vec::with_capacity(len);
    for _ in 0..len {
        ops.push(random_joint_op_uniform(&mut rng, key_subset));
    }
    ops
}

/// Swarm testing regimes for the guided `sim_storage` slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageRegime {
    Balanced,
    RolloverStorm,
    StreamRelocation,
    CrashStorm,
    CompactionPressure,
    FaultBurst,
}

impl StorageRegime {
    pub const ALL: &'static [StorageRegime] = &[
        StorageRegime::Balanced,
        StorageRegime::RolloverStorm,
        StorageRegime::StreamRelocation,
        StorageRegime::CrashStorm,
        StorageRegime::CompactionPressure,
        StorageRegime::FaultBurst,
    ];
}

/// Generates a deterministic storage workload shaped by a specific swarm regime.
pub fn generate_storage_regime(seed: u64, len: usize, regime: StorageRegime) -> Vec<StorageOp> {
    if matches!(regime, StorageRegime::Balanced) {
        return generate_storage(seed, len);
    }
    let mut rng = SimRng::new(seed ^ 0x9E37_79B9_7F4A_7C15 ^ (regime as u64).wrapping_mul(0xBF58_476D));
    let mut ops = Vec::with_capacity(len);
    let mut open_streams: Vec<(u32, u8)> = Vec::new();
    let mut next_stream_id = 1u32;

    for idx in 0..len {
        if idx + 1 == len {
            ops.push(StorageOp::Basic(SimOperation::Crash {
                mode: random_crash_mode(&mut rng),
            }));
            break;
        }
        let op = match regime {
            StorageRegime::Balanced => unreachable!(),
            StorageRegime::RolloverStorm => match rng.below(10) {
                0..=4 => StorageOp::Basic(SimOperation::Put {
                    key: rng.below(KEY_SPACE) as u8,
                    len: ((rng.below(8) + 4) * 4096) as u32,
                    fill: rng.next_u64(),
                }),
                5 => {
                    let key = rng.below(KEY_SPACE) as u8;
                    let id = next_stream_id;
                    next_stream_id = next_stream_id.wrapping_add(1);
                    open_streams.push((id, key));
                    StorageOp::StreamStart {
                        stream_id: id,
                        key,
                        len: storage_stream_len(seed, &mut rng),
                        fill: rng.next_u64(),
                    }
                }
                6 => StorageOp::Basic(SimOperation::Sync),
                7 => StorageOp::Compact {
                    seal_if_single: rng.below(2) == 0,
                },
                8 => StorageOp::Basic(random_fault(&mut rng)),
                _ => {
                    open_streams.clear();
                    StorageOp::Basic(SimOperation::Crash {
                        mode: random_crash_mode(&mut rng),
                    })
                }
            },
            StorageRegime::StreamRelocation => match rng.below(10) {
                0..=2 => {
                    let key = rng.below(4) as u8;
                    let id = next_stream_id;
                    next_stream_id = next_stream_id.wrapping_add(1);
                    open_streams.push((id, key));
                    StorageOp::StreamStart {
                        stream_id: id,
                        key,
                        len: storage_stream_len(seed, &mut rng),
                        fill: rng.next_u64(),
                    }
                }
                3..=5 => {
                    let key = if !open_streams.is_empty() && rng.below(4) != 0 {
                        open_streams[rng.below(open_streams.len() as u64) as usize].1
                    } else {
                        rng.below(4) as u8
                    };
                    if rng.below(3) == 0 {
                        StorageOp::Basic(SimOperation::Delete { key })
                    } else {
                        StorageOp::Basic(SimOperation::Put {
                            key,
                            len: random_put_len(&mut rng),
                            fill: rng.next_u64(),
                        })
                    }
                }
                6 => {
                    if let Some((id, _)) = (!open_streams.is_empty()).then(|| {
                        let i = rng.below(open_streams.len() as u64) as usize;
                        open_streams.remove(i)
                    }) {
                        if rng.below(3) == 0 {
                            StorageOp::StreamAbort { stream_id: id }
                        } else {
                            StorageOp::StreamFinish { stream_id: id }
                        }
                    } else {
                        StorageOp::VerifyRead {
                            key: rng.below(4) as u8,
                        }
                    }
                }
                7..=8 => StorageOp::Basic(random_fault(&mut rng)),
                _ => {
                    open_streams.clear();
                    StorageOp::Basic(SimOperation::Crash {
                        mode: random_crash_mode(&mut rng),
                    })
                }
            },
            StorageRegime::CrashStorm => match rng.below(10) {
                0..=2 => StorageOp::Basic(SimOperation::Put {
                    key: rng.below(KEY_SPACE) as u8,
                    len: random_put_len(&mut rng),
                    fill: rng.next_u64(),
                }),
                3 => StorageOp::MultipartPut {
                    key: rng.below(KEY_SPACE) as u8,
                    parts: vec![(4096, rng.next_u64()), (2048, rng.next_u64())],
                    fill: rng.next_u64(),
                },
                4 => StorageOp::Basic(SimOperation::Sync),
                5 => StorageOp::Basic(random_fault(&mut rng)),
                6 => StorageOp::ProbeJournalReadFault {
                    fault: if rng.below(2) == 0 {
                        SimFault::Eio
                    } else {
                        SimFault::NoSpace
                    },
                },
                _ => StorageOp::Basic(SimOperation::Crash {
                    mode: random_crash_mode(&mut rng),
                }),
            },
            StorageRegime::CompactionPressure => match rng.below(10) {
                0..=2 => StorageOp::Basic(SimOperation::Put {
                    key: rng.below(KEY_SPACE) as u8,
                    len: random_put_len(&mut rng),
                    fill: rng.next_u64(),
                }),
                3 => StorageOp::Basic(SimOperation::Delete {
                    key: rng.below(KEY_SPACE) as u8,
                }),
                4..=5 => StorageOp::Compact {
                    seal_if_single: rng.below(2) == 0,
                },
                6 => StorageOp::MultipartPut {
                    key: rng.below(KEY_SPACE) as u8,
                    parts: vec![(4096, rng.next_u64()), (2048, rng.next_u64())],
                    fill: rng.next_u64(),
                },
                7 => StorageOp::Basic(random_fault(&mut rng)),
                8 => StorageOp::Basic(SimOperation::Sync),
                _ => StorageOp::Basic(SimOperation::Crash {
                    mode: random_crash_mode(&mut rng),
                }),
            },
            StorageRegime::FaultBurst => match rng.below(10) {
                0..=3 => match random_fault(&mut rng) {
                    SimOperation::Fault {
                        file: SimFileKind::Journal,
                        op: SimOp::Read,
                        fault,
                    } => StorageOp::ProbeJournalReadFault { fault },
                    other => StorageOp::Basic(other),
                },
                4..=5 => StorageOp::Basic(SimOperation::Put {
                    key: rng.below(KEY_SPACE) as u8,
                    len: random_put_len(&mut rng),
                    fill: rng.next_u64(),
                }),
                6 => StorageOp::Basic(SimOperation::Sync),
                7 => StorageOp::VerifyRead {
                    key: rng.below(KEY_SPACE) as u8,
                },
                8 => StorageOp::Compact {
                    seal_if_single: rng.below(2) == 0,
                },
                _ => StorageOp::Basic(SimOperation::Crash {
                    mode: random_crash_mode(&mut rng),
                }),
            },
        };
        ops.push(op);
    }
    ops
}

/// Swarm testing regimes for the guided `sim_joint_storage` slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JointRegime {
    Balanced,
    TornManifestFaults,
    MetaCompactionDepth,
    RolloverAndCompaction,
    JointFaultStorm,
}

impl JointRegime {
    pub const ALL: &'static [JointRegime] = &[
        JointRegime::Balanced,
        JointRegime::TornManifestFaults,
        JointRegime::MetaCompactionDepth,
        JointRegime::RolloverAndCompaction,
        JointRegime::JointFaultStorm,
    ];
}

/// Generates a deterministic joint workload shaped by a specific swarm regime.
pub fn generate_joint_regime(seed: u64, len: usize, regime: JointRegime) -> Vec<JointOp> {
    if matches!(regime, JointRegime::Balanced) {
        return generate_joint(seed, len);
    }
    let mut rng = SimRng::new(seed ^ 0x5151_2323_8787_ABCD ^ (regime as u64).wrapping_mul(0x94D0_49BB));
    let mut ops = Vec::with_capacity(len);
    for idx in 0..len {
        if idx + 1 == len {
            ops.push(JointOp::Crash {
                mode: random_crash_mode(&mut rng),
            });
            break;
        }
        let op = match regime {
            JointRegime::Balanced => unreachable!(),
            JointRegime::TornManifestFaults => match rng.below(10) {
                0..=1 => JointOp::Put {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                    len: joint_put_len(&mut rng),
                    fill: rng.next_u64(),
                },
                2..=4 => JointOp::FlushMeta,
                5..=6 => JointOp::Fault {
                    file: if rng.below(2) == 0 {
                        JointFileKind::Manifest
                    } else {
                        JointFileKind::Segment
                    },
                    op: match rng.below(3) {
                        0 => SimOp::Write,
                        1 => SimOp::Sync,
                        _ => SimOp::SetLen,
                    },
                    fault: if rng.below(2) == 0 {
                        SimFault::Eio
                    } else {
                        SimFault::NoSpace
                    },
                },
                7 => JointOp::ProbeReadFault {
                    file: if rng.below(2) == 0 {
                        JointFileKind::Manifest
                    } else {
                        JointFileKind::Segment
                    },
                    fault: if rng.below(2) == 0 {
                        SimFault::Eio
                    } else {
                        SimFault::NoSpace
                    },
                },
                8 => JointOp::VerifyLookup {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                },
                _ => JointOp::Crash {
                    mode: CrashMode::SeededPrefix,
                },
            },
            JointRegime::MetaCompactionDepth => match rng.below(10) {
                0..=3 => JointOp::Put {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                    len: joint_put_len(&mut rng),
                    fill: rng.next_u64(),
                },
                4 => JointOp::Delete {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                },
                5..=6 => JointOp::FlushMeta,
                7..=8 => JointOp::CompactMeta {
                    all: rng.below(3) == 0,
                },
                _ => JointOp::Sync,
            },
            JointRegime::RolloverAndCompaction => match rng.below(10) {
                0..=3 => JointOp::Put {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                    len: ((rng.below(4) + 2) * 4096) as u32,
                    fill: rng.next_u64(),
                },
                4..=5 => JointOp::CompactVolume {
                    seal_if_single: rng.below(2) == 0,
                },
                6 => JointOp::FlushMeta,
                7 => JointOp::Sync,
                8 => JointOp::VerifyLookup {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                },
                _ => JointOp::Crash {
                    mode: random_crash_mode(&mut rng),
                },
            },
            JointRegime::JointFaultStorm => match rng.below(10) {
                0..=3 => random_joint_fault(&mut rng),
                4..=5 => JointOp::ProbeReadFault {
                    file: match rng.below(4) {
                        0 => JointFileKind::Data,
                        1 => JointFileKind::Journal,
                        2 => JointFileKind::Segment,
                        _ => JointFileKind::Manifest,
                    },
                    fault: if rng.below(2) == 0 {
                        SimFault::Eio
                    } else {
                        SimFault::NoSpace
                    },
                },
                6 => JointOp::Put {
                    key: rng.below(JOINT_KEY_SPACE as u64) as u8,
                    len: joint_put_len(&mut rng),
                    fill: rng.next_u64(),
                },
                7 => JointOp::FlushMeta,
                8 => JointOp::CompactMeta { all: false },
                _ => JointOp::Crash {
                    mode: random_crash_mode(&mut rng),
                },
            },
        };
        ops.push(op);
    }
    ops
}

/// One retained corpus entry for deterministic feedback-guided simulation.
#[derive(Clone, Debug)]
pub struct CorpusEntry<Op> {
    pub ops: Vec<Op>,
    pub max_span: u64,
    pub fault_mask: u64,
    pub state_bucket: u64,
    pub novelty_weight: u64,
}

/// Deterministic bounded corpus scored by `(fault_bit, state_bucket)` novelty and fault rarity.
#[derive(Clone, Debug)]
pub struct GuidedCorpus<Op> {
    max_entries: usize,
    entries: Vec<CorpusEntry<Op>>,
    seen_features: BTreeSet<(u8, u64)>,
    fp_hits: [u64; 64],
}

impl<Op: Clone> GuidedCorpus<Op> {
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            entries: Vec::new(),
            seen_features: BTreeSet::new(),
            fp_hits: [0; 64],
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn novel_feature_count(&self) -> usize {
        self.seen_features.len()
    }

    pub fn entries(&self) -> &[CorpusEntry<Op>] {
        &self.entries
    }

    /// Records a run outcome; returns how many new `(fault_bit, state_bucket)` features were discovered.
    pub fn record(&mut self, ops: Vec<Op>, max_span: u64, fault_mask: u64, state_bucket: u64) -> usize {
        let mut novel = 0usize;
        if fault_mask == 0 {
            if self.seen_features.insert((255, state_bucket)) {
                novel += 1;
            }
        } else {
            for bit in 0..64u8 {
                if (fault_mask & (1u64 << bit)) != 0 {
                    self.fp_hits[bit as usize] = self.fp_hits[bit as usize].saturating_add(1);
                    if self.seen_features.insert((bit, state_bucket)) {
                        novel += 1;
                    }
                }
            }
        }

        if novel > 0 {
            self.entries.push(CorpusEntry {
                ops,
                max_span,
                fault_mask,
                state_bucket,
                novelty_weight: novel as u64,
            });
            while self.entries.len() > self.max_entries {
                if let Some((drop_idx, _)) = self
                    .entries
                    .iter()
                    .enumerate()
                    .take(self.entries.len() - 1)
                    .min_by_key(|(_, e)| self.entry_score(e))
                {
                    self.entries.remove(drop_idx);
                } else {
                    break;
                }
            }
        }
        novel
    }

    fn entry_score(&self, entry: &CorpusEntry<Op>) -> u64 {
        let mut score = entry.novelty_weight.saturating_mul(10);
        if entry.fault_mask == 0 {
            return score.saturating_add(1);
        }
        for (bit, &fp_hits) in self.fp_hits.iter().enumerate() {
            if (entry.fault_mask & (1u64 << bit)) != 0 {
                let hits = fp_hits.max(1);
                score = score.saturating_add(1_000_000 / hits);
            }
        }
        score
    }

    /// Selects a parent weighted toward entries exercising rare fault points.
    pub fn select_parent(&self, rng: &mut SimRng) -> Option<&CorpusEntry<Op>> {
        if self.entries.is_empty() {
            return None;
        }
        let mut total = 0u64;
        let mut scores = Vec::with_capacity(self.entries.len());
        for e in &self.entries {
            let s = self.entry_score(e).max(1);
            scores.push(s);
            total = total.saturating_add(s);
        }
        let mut target = rng.below(total.max(1));
        for (idx, s) in scores.into_iter().enumerate() {
            if target < s {
                return Some(&self.entries[idx]);
            }
            target -= s;
        }
        self.entries.last()
    }

    /// Returns an uncovered fault point first, or one of the least-hit points in `required`.
    pub fn rarest_missing_or_low_fp(&self, required: &[FaultPoint], rng: &mut SimRng) -> Option<FaultPoint> {
        if required.is_empty() {
            return None;
        }
        let missing: Vec<FaultPoint> = required
            .iter()
            .copied()
            .filter(|fp| self.fp_hits[fp.bit_index()] == 0)
            .collect();
        if !missing.is_empty() {
            return Some(missing[rng.below(missing.len() as u64) as usize]);
        }
        let min_hits = required
            .iter()
            .map(|fp| self.fp_hits[fp.bit_index()])
            .min()
            .unwrap_or(0);
        let low: Vec<FaultPoint> = required
            .iter()
            .copied()
            .filter(|fp| self.fp_hits[fp.bit_index()] == min_hits)
            .collect();
        Some(low[rng.below(low.len() as u64) as usize])
    }

    /// Merges state and entries from another worker corpus deterministically, preserving the cap.
    pub fn merge_from(&mut self, other: GuidedCorpus<Op>) {
        self.seen_features.extend(other.seen_features);
        for bit in 0..64 {
            self.fp_hits[bit] = self.fp_hits[bit].saturating_add(other.fp_hits[bit]);
        }
        for e in other.entries {
            self.entries.push(e);
        }
        if self.entries.len() > self.max_entries {
            let drained = std::mem::take(&mut self.entries);
            let mut scored: Vec<(u64, usize, CorpusEntry<Op>)> = drained
                .into_iter()
                .enumerate()
                .map(|(i, e)| (self.entry_score(&e), i, e))
                .collect();
            scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            scored.truncate(self.max_entries);
            self.entries = scored.into_iter().map(|(_, _, e)| e).collect();
        }
    }
}

fn target_storage_snippet(fp: FaultPoint, rng: &mut SimRng) -> Vec<StorageOp> {
    let key = rng.below(KEY_SPACE) as u8;
    let id = (rng.below(10_000) + 100) as u32;
    match fp {
        FaultPoint::DataWriteEio => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Write, fault: SimFault::Eio }),
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
        ],
        FaultPoint::DataWriteNoSpace => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Write, fault: SimFault::NoSpace }),
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
        ],
        FaultPoint::DataReadEio => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Read, fault: SimFault::Eio }),
            StorageOp::VerifyRead { key },
        ],
        FaultPoint::DataReadNoSpace => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Read, fault: SimFault::NoSpace }),
            StorageOp::VerifyRead { key },
        ],
        FaultPoint::DataSetLenEio => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::SetLen, fault: SimFault::Eio }),
            StorageOp::Compact { seal_if_single: true },
        ],
        FaultPoint::DataSetLenNoSpace => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::SetLen, fault: SimFault::NoSpace }),
            StorageOp::Compact { seal_if_single: true },
        ],
        FaultPoint::DataSyncEio => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Sync, fault: SimFault::Eio }),
            StorageOp::Basic(SimOperation::Sync),
        ],
        FaultPoint::DataSyncNoSpace => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Sync, fault: SimFault::NoSpace }),
            StorageOp::Basic(SimOperation::Sync),
        ],
        FaultPoint::JournalWriteEio => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::Write, fault: SimFault::Eio }),
            StorageOp::Basic(SimOperation::Put { key, len: 1024, fill: rng.next_u64() }),
        ],
        FaultPoint::JournalWriteNoSpace => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::Write, fault: SimFault::NoSpace }),
            StorageOp::Basic(SimOperation::Put { key, len: 1024, fill: rng.next_u64() }),
        ],
        FaultPoint::JournalReadEio => vec![
            StorageOp::ProbeJournalReadFault { fault: SimFault::Eio },
        ],
        FaultPoint::JournalReadNoSpace => vec![
            StorageOp::ProbeJournalReadFault { fault: SimFault::NoSpace },
        ],
        FaultPoint::JournalSetLenEio => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::SetLen, fault: SimFault::Eio }),
            StorageOp::Compact { seal_if_single: true },
        ],
        FaultPoint::JournalSetLenNoSpace => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::SetLen, fault: SimFault::NoSpace }),
            StorageOp::Compact { seal_if_single: true },
        ],
        FaultPoint::JournalSyncEio => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 1024, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::Sync, fault: SimFault::Eio }),
            StorageOp::Basic(SimOperation::Sync),
        ],
        FaultPoint::JournalSyncNoSpace => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 1024, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::Sync, fault: SimFault::NoSpace }),
            StorageOp::Basic(SimOperation::Sync),
        ],
        FaultPoint::CrashDropUnsynced | FaultPoint::CrashBeforeSync => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Crash { mode: CrashMode::DropUnsynced }),
        ],
        FaultPoint::CrashSeededPrefix | FaultPoint::CrashTornWrite | FaultPoint::CrashTorn4kBlock => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 8192, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Crash { mode: CrashMode::SeededPrefix }),
        ],
        FaultPoint::CrashAfterSync | FaultPoint::JournalRetryFlushed => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Sync),
            StorageOp::Basic(SimOperation::Crash { mode: CrashMode::DropUnsynced }),
        ],
        FaultPoint::LateFailJournalAfterRecord => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Journal, op: SimOp::Write, fault: SimFault::Eio }),
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Sync),
        ],
        FaultPoint::LateFailSyncAfterRecord => vec![
            StorageOp::Basic(SimOperation::Fault { file: SimFileKind::Data, op: SimOp::Sync, fault: SimFault::Eio }),
            StorageOp::Basic(SimOperation::Put { key, len: 4096, fill: rng.next_u64() }),
        ],
        FaultPoint::StreamRelocated | FaultPoint::StreamLateFailNoRelocate => vec![
            StorageOp::StreamStart { stream_id: id, key, len: 8192, fill: rng.next_u64() },
            StorageOp::Basic(SimOperation::Put { key, len: 2048, fill: rng.next_u64() }),
            StorageOp::StreamFinish { stream_id: id },
        ],
        FaultPoint::StreamAbandonedGap => vec![
            StorageOp::StreamStart { stream_id: id, key, len: 4096, fill: rng.next_u64() },
            StorageOp::StreamAbort { stream_id: id },
        ],
        FaultPoint::CompactionMovedLive => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 16384, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Delete { key: (key + 1) % (KEY_SPACE as u8) }),
            StorageOp::Compact { seal_if_single: true },
        ],
        FaultPoint::CompactionBusyInFlight => vec![
            StorageOp::StreamStart { stream_id: id, key, len: 8192, fill: rng.next_u64() },
            StorageOp::Compact { seal_if_single: true },
            StorageOp::StreamFinish { stream_id: id },
        ],
        FaultPoint::MultipartManifestRecovered => vec![
            StorageOp::MultipartPut { key, parts: vec![(4096, rng.next_u64()), (4096, rng.next_u64())], fill: rng.next_u64() },
            StorageOp::Basic(SimOperation::Crash { mode: CrashMode::DropUnsynced }),
        ],
        FaultPoint::VolumeRollover => vec![
            StorageOp::Basic(SimOperation::Put { key, len: 49152, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Put { key: (key + 1) % (KEY_SPACE as u8), len: 49152, fill: rng.next_u64() }),
            StorageOp::Basic(SimOperation::Put { key: (key + 2) % (KEY_SPACE as u8), len: 49152, fill: rng.next_u64() }),
        ],
        _ => vec![StorageOp::Basic(random_fault(rng))],
    }
}

fn target_joint_snippet(fp: FaultPoint, rng: &mut SimRng) -> Vec<JointOp> {
    let key = rng.below(JOINT_KEY_SPACE as u64) as u8;
    let fill = rng.next_u64();
    let fault_op = |file: JointFileKind, op: SimOp, fault: SimFault| -> Vec<JointOp> {
        vec![
            JointOp::Put { key, len: 4096, fill },
            JointOp::Fault { file, op, fault },
            JointOp::FlushMeta,
            JointOp::CompactMeta { all: true },
        ]
    };
    match fp {
        FaultPoint::DataWriteEio => vec![
            JointOp::Fault { file: JointFileKind::Data, op: SimOp::Write, fault: SimFault::Eio },
            JointOp::Put { key, len: 4096, fill: rng.next_u64() },
        ],
        FaultPoint::DataWriteNoSpace => vec![
            JointOp::Fault { file: JointFileKind::Data, op: SimOp::Write, fault: SimFault::NoSpace },
            JointOp::Put { key, len: 4096, fill: rng.next_u64() },
        ],
        FaultPoint::DataReadEio => vec![
            JointOp::Put { key, len: 4096, fill: rng.next_u64() },
            JointOp::ProbeReadFault { file: JointFileKind::Data, fault: SimFault::Eio },
        ],
        FaultPoint::DataReadNoSpace => vec![
            JointOp::Put { key, len: 4096, fill: rng.next_u64() },
            JointOp::ProbeReadFault { file: JointFileKind::Data, fault: SimFault::NoSpace },
        ],
        FaultPoint::DataSetLenEio => fault_op(JointFileKind::Data, SimOp::SetLen, SimFault::Eio),
        FaultPoint::DataSetLenNoSpace => fault_op(JointFileKind::Data, SimOp::SetLen, SimFault::NoSpace),
        FaultPoint::DataSyncEio => fault_op(JointFileKind::Data, SimOp::Sync, SimFault::Eio),
        FaultPoint::DataSyncNoSpace => fault_op(JointFileKind::Data, SimOp::Sync, SimFault::NoSpace),
        FaultPoint::JournalWriteEio => vec![
            JointOp::Fault { file: JointFileKind::Journal, op: SimOp::Write, fault: SimFault::Eio },
            JointOp::Put { key, len: 2048, fill: rng.next_u64() },
        ],
        FaultPoint::JournalWriteNoSpace => vec![
            JointOp::Fault { file: JointFileKind::Journal, op: SimOp::Write, fault: SimFault::NoSpace },
            JointOp::Put { key, len: 2048, fill: rng.next_u64() },
        ],
        FaultPoint::JournalReadEio => vec![JointOp::ProbeReadFault { file: JointFileKind::Journal, fault: SimFault::Eio }],
        FaultPoint::JournalReadNoSpace => vec![JointOp::ProbeReadFault { file: JointFileKind::Journal, fault: SimFault::NoSpace }],
        FaultPoint::JournalSetLenEio => fault_op(JointFileKind::Journal, SimOp::SetLen, SimFault::Eio),
        FaultPoint::JournalSetLenNoSpace => fault_op(JointFileKind::Journal, SimOp::SetLen, SimFault::NoSpace),
        FaultPoint::JournalSyncEio => fault_op(JointFileKind::Journal, SimOp::Sync, SimFault::Eio),
        FaultPoint::JournalSyncNoSpace => fault_op(JointFileKind::Journal, SimOp::Sync, SimFault::NoSpace),
        FaultPoint::SegmentWriteEio => fault_op(JointFileKind::Segment, SimOp::Write, SimFault::Eio),
        FaultPoint::SegmentWriteNoSpace => fault_op(JointFileKind::Segment, SimOp::Write, SimFault::NoSpace),
        FaultPoint::SegmentReadEio => vec![JointOp::ProbeReadFault { file: JointFileKind::Segment, fault: SimFault::Eio }],
        FaultPoint::SegmentReadNoSpace => vec![JointOp::ProbeReadFault { file: JointFileKind::Segment, fault: SimFault::NoSpace }],
        FaultPoint::SegmentSetLenEio => fault_op(JointFileKind::Segment, SimOp::SetLen, SimFault::Eio),
        FaultPoint::SegmentSetLenNoSpace => fault_op(JointFileKind::Segment, SimOp::SetLen, SimFault::NoSpace),
        FaultPoint::SegmentSyncEio => fault_op(JointFileKind::Segment, SimOp::Sync, SimFault::Eio),
        FaultPoint::SegmentSyncNoSpace => fault_op(JointFileKind::Segment, SimOp::Sync, SimFault::NoSpace),
        FaultPoint::ManifestWriteEio => fault_op(JointFileKind::Manifest, SimOp::Write, SimFault::Eio),
        FaultPoint::ManifestWriteNoSpace => fault_op(JointFileKind::Manifest, SimOp::Write, SimFault::NoSpace),
        FaultPoint::ManifestReadEio => vec![JointOp::ProbeReadFault { file: JointFileKind::Manifest, fault: SimFault::Eio }],
        FaultPoint::ManifestReadNoSpace => vec![JointOp::ProbeReadFault { file: JointFileKind::Manifest, fault: SimFault::NoSpace }],
        FaultPoint::ManifestSetLenEio => fault_op(JointFileKind::Manifest, SimOp::SetLen, SimFault::Eio),
        FaultPoint::ManifestSetLenNoSpace => fault_op(JointFileKind::Manifest, SimOp::SetLen, SimFault::NoSpace),
        FaultPoint::ManifestSyncEio => fault_op(JointFileKind::Manifest, SimOp::Sync, SimFault::Eio),
        FaultPoint::ManifestSyncNoSpace => fault_op(JointFileKind::Manifest, SimOp::Sync, SimFault::NoSpace),
        FaultPoint::MetaFlushCommitted | FaultPoint::MetaManifestSlotSwitch => vec![
            JointOp::Put { key, len: 2048, fill: rng.next_u64() },
            JointOp::FlushMeta,
            JointOp::Put { key: (key + 1) % JOINT_KEY_SPACE, len: 2048, fill: rng.next_u64() },
            JointOp::FlushMeta,
        ],
        FaultPoint::MetaCompactL0ToL1 | FaultPoint::MetaCompactDeeperLevel => vec![
            JointOp::Put { key, len: 1024, fill: rng.next_u64() },
            JointOp::FlushMeta,
            JointOp::Put { key: (key + 1) % JOINT_KEY_SPACE, len: 1024, fill: rng.next_u64() },
            JointOp::FlushMeta,
            JointOp::CompactMeta { all: true },
        ],
        FaultPoint::MetaManifestTornFallback => vec![
            JointOp::Put { key, len: 4096, fill: rng.next_u64() },
            JointOp::FlushMeta,
            JointOp::Crash { mode: CrashMode::SeededPrefix },
        ],
        FaultPoint::VolumeRollover | FaultPoint::CompactionMovedLive => vec![
            JointOp::Put { key, len: 12288, fill: rng.next_u64() },
            JointOp::Put { key: (key + 1) % JOINT_KEY_SPACE, len: 12288, fill: rng.next_u64() },
            JointOp::CompactVolume { seal_if_single: true },
        ],
        FaultPoint::CrashAfterSync | FaultPoint::JournalRetryFlushed => vec![
            JointOp::Put { key, len: 2048, fill: rng.next_u64() },
            JointOp::Sync,
            JointOp::Crash { mode: CrashMode::DropUnsynced },
        ],
        _ => vec![
            JointOp::Put { key, len: 4096, fill: rng.next_u64() },
            JointOp::Crash { mode: random_crash_mode(rng) },
        ],
    }
}

fn mutate_slice_ops<Op: Clone>(
    parent: &[Op],
    mate: Option<&[Op]>,
    rng: &mut SimRng,
    target_len: usize,
    snippet: Vec<Op>,
    mut gen_op: impl FnMut(&mut SimRng) -> Op,
) -> Vec<Op> {
    if target_len == 0 {
        return Vec::new();
    }
    let mut ops = if parent.is_empty() {
        let mut v = Vec::with_capacity(target_len);
        for _ in 0..target_len {
            v.push(gen_op(rng));
        }
        v
    } else {
        parent.to_vec()
    };

    // Crossover splice from mate if provided (~40%).
    if let Some(m) = mate {
        if !m.is_empty() && !ops.is_empty() && rng.below(5) < 2 {
            let cut_dst = rng.below(ops.len() as u64) as usize;
            let src_start = rng.below(m.len() as u64) as usize;
            let max_span = (m.len() - src_start).min(ops.len() - cut_dst).clamp(1, 8);
            let span = (rng.below(max_span as u64) as usize + 1).min(m.len() - src_start).min(ops.len() - cut_dst);
            ops[cut_dst..(span + cut_dst)].clone_from_slice(&m[src_start..(span + src_start)]);
        }
    }

    // Point/havoc edits (3..=7 edits or swaps) to combine state regimes with faults.
    let num_edits = (rng.below(5) + 3) as usize;
    for _ in 0..num_edits {
        if ops.is_empty() {
            break;
        }
        let pos = rng.below(ops.len() as u64) as usize;
        if rng.below(4) == 0 && ops.len() > 1 {
            let other = rng.below(ops.len() as u64) as usize;
            ops.swap(pos, other);
        } else {
            ops[pos] = gen_op(rng);
        }
    }

    // Splice rare fault-targeting snippet when requested.
    if !snippet.is_empty() && !ops.is_empty() {
        let pos = rng.below(ops.len().saturating_sub(snippet.len()).max(1) as u64) as usize;
        for (offset, sop) in snippet.into_iter().enumerate() {
            if pos + offset < ops.len() {
                ops[pos + offset] = sop;
            }
        }
    }

    if ops.len() > target_len {
        let start = rng.below((ops.len() - target_len + 1) as u64) as usize;
        ops = ops[start..start + target_len].to_vec();
    }
    while ops.len() < target_len {
        ops.push(gen_op(rng));
    }
    ops
}

/// Deterministically mutates a storage op sequence, optionally splicing a mate and/or a targeted
/// fault micro-sequence, preserving `target_len`.
pub fn mutate_storage_ops(
    parent: &[StorageOp],
    mate: Option<&[StorageOp]>,
    rng: &mut SimRng,
    target_len: usize,
    target_fp: Option<FaultPoint>,
) -> Vec<StorageOp> {
    let snippet = target_fp
        .map(|fp| target_storage_snippet(fp, rng))
        .unwrap_or_default();
    let mut next_stream_id = (rng.below(50_000) as u32) + 1;
    let mut ops = mutate_slice_ops(parent, mate, rng, target_len, snippet, |r| {
        random_storage_op_uniform(r, KEY_SPACE, &mut next_stream_id)
    });
    if target_fp.is_some() && !ops.is_empty() {
        for _ in 0..2 {
            let extra_fp = FaultPoint::ALL[rng.below(FaultPoint::ALL.len() as u64) as usize];
            let extra_snip = target_storage_snippet(extra_fp, rng);
            let pos = rng.below(ops.len().saturating_sub(extra_snip.len()).max(1) as u64) as usize;
            for (offset, sop) in extra_snip.into_iter().enumerate() {
                if pos + offset < ops.len() {
                    ops[pos + offset] = sop;
                }
            }
        }
    }
    ops
}

/// Deterministically mutates a joint op sequence, optionally splicing a mate and/or a targeted
/// fault micro-sequence, preserving `target_len`.
pub fn mutate_joint_ops(
    parent: &[JointOp],
    mate: Option<&[JointOp]>,
    rng: &mut SimRng,
    target_len: usize,
    target_fp: Option<FaultPoint>,
) -> Vec<JointOp> {
    let mut snippet = target_fp
        .map(|fp| target_joint_snippet(fp, rng))
        .unwrap_or_default();
    if target_fp.is_some() && rng.below(3) != 0 {
        let extra = FaultPoint::JOINT_ALL[rng.below(FaultPoint::JOINT_ALL.len() as u64) as usize];
        snippet.extend(target_joint_snippet(extra, rng));
    }
    mutate_slice_ops(parent, mate, rng, target_len, snippet, |r| {
        random_joint_op_uniform(r, JOINT_KEY_SPACE as u64)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn has_put_then_delete_key3(ops: &[SimOperation]) -> bool {
        let mut saw_put = false;
        for op in ops {
            match op {
                SimOperation::Put { key: 3, .. } => saw_put = true,
                SimOperation::Delete { key: 3 } if saw_put => return true,
                _ => {}
            }
        }
        false
    }

    #[test]
    fn same_seed_same_sequence_and_different_seeds_differ() {
        assert!(generate(0, 0).is_empty());
        for seed in 0..1000u64 {
            let a = generate(seed, 50);
            let b = generate(seed, 50);
            assert_eq!(a.len(), 50, "seed {seed}");
            assert_eq!(a, b, "seed {seed} must be deterministic");
        }
        let mut different = 0usize;
        for i in 0..1000u64 {
            let a = generate(i, 50);
            let b = generate(i + 10_000, 50);
            if a != b {
                different += 1;
            }
        }
        assert!(different >= 990, "expected >= 990/1000 differing pairs, got {different}");
    }

    #[test]
    fn weights_keys_lengths_and_crash_cadence_hold() {
        let ops = generate(0x5eed_cafe, 100_000);
        assert_eq!(ops.len(), 100_000);

        let mut puts = 0usize;
        let mut deletes = 0usize;
        let mut syncs = 0usize;
        let mut faults = 0usize;
        let mut crashes = 0usize;
        let mut keys = BTreeSet::new();
        let mut has_small = false;
        let mut has_medium = false;
        let mut has_large = false;
        let mut has_512_mult = false;
        let mut has_4096_mult = false;
        let mut has_non_sector = false;
        let mut fault_files = BTreeSet::new();
        let mut fault_ops = BTreeSet::new();
        let mut fault_kinds = BTreeSet::new();
        let mut crash_modes = BTreeSet::new();

        for op in &ops {
            match *op {
                SimOperation::Put { key, len, .. } => {
                    puts += 1;
                    assert!(key < 8, "key out of 0..8: {key}");
                    keys.insert(key);
                    assert!((1..=65536).contains(&len), "len out of 1..=65536: {len}");
                    if len <= 512 {
                        has_small = true;
                    } else if len <= 8192 {
                        has_medium = true;
                    } else if len >= 32768 {
                        has_large = true;
                    }
                    if len % 4096 == 0 {
                        has_4096_mult = true;
                    } else if len % 512 == 0 {
                        has_512_mult = true;
                    } else {
                        has_non_sector = true;
                    }
                }
                SimOperation::Delete { key } => {
                    deletes += 1;
                    assert!(key < 8, "key out of 0..8: {key}");
                    keys.insert(key);
                }
                SimOperation::Sync => syncs += 1,
                SimOperation::Fault { file, op, fault } => {
                    faults += 1;
                    fault_files.insert(matches!(file, SimFileKind::Data));
                    fault_ops.insert(match op {
                        SimOp::Write => 0u8,
                        SimOp::Read => 1,
                        SimOp::SetLen => 2,
                        SimOp::Sync => 3,
                    });
                    fault_kinds.insert(matches!(fault, SimFault::Eio));
                }
                SimOperation::Crash { mode } => {
                    crashes += 1;
                    crash_modes.insert(matches!(mode, CrashMode::DropUnsynced));
                }
            }
        }

        // Within 3 percentage points of 50 / 15 / 15 / 10 / 10 over 100,000 ops.
        assert!((47_000..=53_000).contains(&puts), "puts = {puts}");
        assert!((12_000..=18_000).contains(&deletes), "deletes = {deletes}");
        assert!((12_000..=18_000).contains(&syncs), "syncs = {syncs}");
        assert!((7_000..=13_000).contains(&faults), "faults = {faults}");
        assert!((7_000..=13_000).contains(&crashes), "crashes = {crashes}");

        assert!(keys.len() <= 8 && keys.len() == 8, "distinct keys = {:?}", keys);
        assert!(has_small && has_medium && has_large, "length spread missing: small={has_small} med={has_medium} large={has_large}");
        assert!(has_512_mult && has_4096_mult && has_non_sector, "sector coverage missing: 512={has_512_mult} 4096={has_4096_mult} non={has_non_sector}");
        assert_eq!(fault_files.len(), 2);
        assert_eq!(fault_ops.len(), 4);
        assert_eq!(fault_kinds.len(), 2);
        assert_eq!(crash_modes.len(), 2);

        for (idx, window) in ops.windows(50).enumerate() {
            assert!(
                window.iter().any(|op| matches!(op, SimOperation::Crash { .. })),
                "window starting at {idx} of 50 ops had no Crash"
            );
        }
        for seed in 0..20u64 {
            let short = generate(seed, 50);
            assert!(
                short.iter().any(|op| matches!(op, SimOperation::Crash { .. })),
                "50-op run for seed {seed} had no Crash"
            );
        }
    }

    #[test]
    fn shrink_finds_minimal_put_then_delete_and_empty_when_empty_fails() {
        let short = generate(1, 50);
        assert!(shrink(&short, |_| true).is_empty(), "empty fails -> must shrink to empty");
        assert!(shrink(&[], |_| true).is_empty(), "empty input -> empty");

        let seed = (0..1000u64)
            .find(|&s| has_put_then_delete_key3(&generate(s, 500)))
            .expect("some seed produces Put(3) followed by Delete(3) in 500 ops");
        let ops = generate(seed, 500);
        let shrunk = shrink(&ops, has_put_then_delete_key3);
        assert_eq!(
            shrunk,
            vec![
                SimOperation::Put { key: 3, len: 0, fill: 0 },
                SimOperation::Delete { key: 3 },
            ],
            "seed {seed}: expected exact 2-op minimal Put(3) + Delete(3)"
        );
    }

    #[test]
    fn shrink_output_is_one_minimal_and_simplifies_puts() {
        let mut tested = 0usize;
        for seed in 0..500u64 {
            if tested == 50 {
                break;
            }
            let ops = generate(seed, 200);
            let target_key = (seed % 8) as u8;
            let variant = tested % 5;
            let mut pred = |seq: &[SimOperation]| -> bool {
                match variant {
                    0 => {
                        let mut saw_put = false;
                        for op in seq {
                            match op {
                                SimOperation::Put { key, .. } if *key == target_key => saw_put = true,
                                SimOperation::Crash { .. } if saw_put => return true,
                                _ => {}
                            }
                        }
                        false
                    }
                    1 => {
                        let mut stage = 0u8;
                        for op in seq {
                            match op {
                                SimOperation::Fault { .. } if stage == 0 => stage = 1,
                                SimOperation::Sync if stage == 1 => stage = 2,
                                SimOperation::Crash { .. } if stage == 2 => return true,
                                _ => {}
                            }
                        }
                        false
                    }
                    2 => {
                        let mut stage = 0u8;
                        for op in seq {
                            match op {
                                SimOperation::Put { key, .. } if *key == target_key && stage == 0 => stage = 1,
                                SimOperation::Delete { key } if *key == target_key && stage == 1 => stage = 2,
                                SimOperation::Put { key, .. } if *key == target_key && stage == 2 => return true,
                                _ => {}
                            }
                        }
                        false
                    }
                    3 => {
                        let mut saw_big_put = false;
                        for op in seq {
                            match op {
                                SimOperation::Put { len, .. } if *len >= 4097 => saw_big_put = true,
                                SimOperation::Crash { .. } if saw_big_put => return true,
                                _ => {}
                            }
                        }
                        false
                    }
                    _ => seq.iter().filter(|op| matches!(op, SimOperation::Crash { .. })).count() >= 3,
                }
            };

            if !pred(&ops) {
                continue;
            }
            tested += 1;

            let shrunk = shrink(&ops, &mut pred);
            assert!(pred(&shrunk), "seed {seed} (variant {variant}): shrunk sequence no longer fails");
            assert!(!shrunk.is_empty(), "seed {seed} (variant {variant}): shrunk sequence unexpectedly empty");
            for idx in 0..shrunk.len() {
                let mut without = shrunk.clone();
                without.remove(idx);
                assert!(
                    !pred(&without),
                    "seed {seed} (variant {variant}): shrunk {shrunk:?} is not 1-minimal (removing index {idx} still fails)"
                );
            }
        }
        assert_eq!(tested, 50, "expected 50 seeded failing inputs");

        // Explicit Put simplification checks: len and fill when ignored, when thresholded, and
        // preserving 1-minimality if Put simplification makes another operation redundant.
        let ops_ignore = vec![
            SimOperation::Sync,
            SimOperation::Put { key: 2, len: 12345, fill: 0xdead_beef },
            SimOperation::Crash { mode: CrashMode::DropUnsynced },
        ];
        let shrunk_ignore = shrink(&ops_ignore, |seq| {
            seq.iter().any(|op| matches!(op, SimOperation::Put { key: 2, .. }))
        });
        assert_eq!(shrunk_ignore, vec![SimOperation::Put { key: 2, len: 0, fill: 0 }]);

        let ops_len_thresh = vec![
            SimOperation::Delete { key: 1 },
            SimOperation::Put { key: 2, len: 16384, fill: 0x1234_5678 },
        ];
        let shrunk_len = shrink(&ops_len_thresh, |seq| {
            seq.iter().any(|op| matches!(op, SimOperation::Put { key: 2, len, .. } if *len >= 4097))
        });
        assert_eq!(shrunk_len, vec![SimOperation::Put { key: 2, len: 4097, fill: 0 }]);

        let ops_fill_needed = vec![
            SimOperation::Put { key: 5, len: 500, fill: 77 },
            SimOperation::Sync,
        ];
        let shrunk_fill = shrink(&ops_fill_needed, |seq| {
            seq.iter().any(|op| matches!(op, SimOperation::Put { key: 5, len, fill } if *len >= 1 && *fill != 0))
        });
        assert_eq!(shrunk_fill, vec![SimOperation::Put { key: 5, len: 1, fill: 77 }]);

        // Interaction: simplifying fill -> 0 makes the second op redundant; output must stay 1-minimal.
        let ops_interact = vec![
            SimOperation::Put { key: 1, len: 100, fill: 99 },
            SimOperation::Put { key: 2, len: 100, fill: 0 },
        ];
        let interact_pred = |seq: &[SimOperation]| {
            let has_k1_99 = seq.iter().any(|op| matches!(op, SimOperation::Put { key: 1, fill: 99, .. }));
            let has_k1_0 = seq.iter().any(|op| matches!(op, SimOperation::Put { key: 1, fill: 0, .. }));
            let has_k2 = seq.iter().any(|op| matches!(op, SimOperation::Put { key: 2, .. }));
            (has_k1_99 && has_k2) || has_k1_0
        };
        let shrunk_interact = shrink(&ops_interact, interact_pred);
        assert_eq!(shrunk_interact, vec![SimOperation::Put { key: 1, len: 0, fill: 0 }]);
    }

    #[test]
    fn storage_generator_is_deterministic_and_shrinks() {
        let a = generate_storage(42, 60);
        let b = generate_storage(42, 60);
        assert_eq!(a, b);
        assert_eq!(a.len(), 60);
        assert!(matches!(a.last(), Some(StorageOp::Basic(SimOperation::Crash { .. }))));

        let shrunk = shrink_storage(&a, |seq| {
            seq.iter().any(|op| matches!(op, StorageOp::Compact { .. }))
                && seq.iter().any(|op| matches!(op, StorageOp::Basic(SimOperation::Crash { .. })))
        });
        assert_eq!(shrunk.len(), 2);
    }

    #[test]
    fn joint_generator_is_deterministic_and_shrinks() {
        let a = generate_joint(408, 60);
        let b = generate_joint(408, 60);
        assert_eq!(a, b);
        assert_eq!(a.len(), 60);
        assert!(matches!(a.last(), Some(JointOp::Crash { .. })));

        let shrunk = shrink_joint(&a, |seq| {
            seq.iter().any(|op| matches!(op, JointOp::FlushMeta))
                && seq.iter().any(|op| matches!(op, JointOp::Crash { .. }))
        });
        assert_eq!(shrunk.len(), 2);
    }

    #[test]
    fn sim_mode_ratio_is_80_guided_20_unguided() {
        let total = 1_000u64;
        let guided = (0..total).filter(|&i| sim_mode_for_index(i) == SimMode::Guided).count();
        let unguided = (0..total).filter(|&i| sim_mode_for_index(i) == SimMode::Unguided).count();
        assert_eq!(guided, 800);
        assert_eq!(unguided, 200);
    }

    #[test]
    fn unguided_and_regime_generators_are_deterministic_and_diverse() {
        for seed in 0..20u64 {
            assert_eq!(generate_storage_unguided(seed, 48), generate_storage_unguided(seed, 48));
            assert_eq!(generate_joint_unguided(seed, 48), generate_joint_unguided(seed, 48));
            assert_eq!(unguided_span(seed), unguided_span(seed));
            assert_eq!(joint_unguided_span(seed), joint_unguided_span(seed));
        }
        for &r in StorageRegime::ALL {
            let s1 = generate_storage_regime(17, 48, r);
            let s2 = generate_storage_regime(17, 48, r);
            assert_eq!(s1, s2);
            assert_eq!(s1.len(), 48);
        }
        for &r in JointRegime::ALL {
            let j1 = generate_joint_regime(19, 48, r);
            let j2 = generate_joint_regime(19, 48, r);
            assert_eq!(j1, j2);
            assert_eq!(j1.len(), 48);
        }
    }

    #[test]
    fn guided_corpus_and_mutators_are_deterministic_and_favor_rare_points() {
        use crate::sim::FaultPoint;

        let mut corpus: GuidedCorpus<StorageOp> = GuidedCorpus::new(4);
        assert!(corpus.is_empty());

        let common_fp = FaultPoint::DataWriteEio;
        let rare_fp = FaultPoint::VolumeRollover;
        let common_mask = 1u64 << common_fp.bit_index();
        let rare_mask = 1u64 << rare_fp.bit_index();

        // Admit first entry with common_fp, then repeat same feature (must not admit).
        let base_ops = generate_storage_regime(1, 24, StorageRegime::Balanced);
        assert_eq!(corpus.record(base_ops.clone(), 128 * 1024, common_mask, 1), 1);
        assert_eq!(corpus.len(), 1);
        assert_eq!(corpus.record(base_ops.clone(), 128 * 1024, common_mask, 1), 0);
        assert_eq!(corpus.len(), 1);

        // Repeat common_fp in different state bucket so its hit count grows.
        assert_eq!(corpus.record(base_ops.clone(), 128 * 1024, common_mask, 2), 1);
        assert_eq!(corpus.record(base_ops.clone(), 128 * 1024, common_mask, 3), 1);

        // Admit rare_fp once; select_parent must favor rare_fp parent, and rarest_missing_or_low_fp finds missing first.
        let rare_ops = generate_storage_regime(2, 24, StorageRegime::RolloverStorm);
        assert_eq!(corpus.record(rare_ops.clone(), 32 * 1024, rare_mask, 9), 1);
        assert_eq!(corpus.len(), 4);
        assert_eq!(corpus.novel_feature_count(), 4);

        let missing = corpus.rarest_missing_or_low_fp(&[common_fp, rare_fp, FaultPoint::StreamRelocated], &mut SimRng::new(5));
        assert_eq!(missing, Some(FaultPoint::StreamRelocated));

        // Capped at max_entries = 4: new novel entry keeps corpus bounded.
        assert_eq!(corpus.record(base_ops.clone(), 128 * 1024, rare_mask, 10), 1);
        assert_eq!(corpus.len(), 4);

        // Mutators stay deterministic and respect target_len.
        let mut r1 = SimRng::new(99);
        let mut r2 = SimRng::new(99);
        let m1 = mutate_storage_ops(&base_ops, Some(&rare_ops), &mut r1, 24, Some(FaultPoint::VolumeRollover));
        let m2 = mutate_storage_ops(&base_ops, Some(&rare_ops), &mut r2, 24, Some(FaultPoint::VolumeRollover));
        assert_eq!(m1, m2);
        assert_eq!(m1.len(), 24);

        let j_a = generate_joint_regime(3, 24, JointRegime::Balanced);
        let j_b = generate_joint_regime(4, 24, JointRegime::TornManifestFaults);
        let mut jr1 = SimRng::new(77);
        let mut jr2 = SimRng::new(77);
        let jm1 = mutate_joint_ops(&j_a, Some(&j_b), &mut jr1, 24, Some(FaultPoint::MetaManifestTornFallback));
        let jm2 = mutate_joint_ops(&j_a, Some(&j_b), &mut jr2, 24, Some(FaultPoint::MetaManifestTornFallback));
        assert_eq!(jm1, jm2);
        assert_eq!(jm1.len(), 24);
    }
}
