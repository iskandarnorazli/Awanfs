//! Multi-buffer SIMD MD5 for concurrent PUT ETags (EXP-490).
//!
//! Pure-Rust multi-lane MD5 block compressors (`SSE2` 4-lane, `AVX2` 8-lane,
//! `AVX-512VL` 4/8-lane, `AVX-512F` 16-lane, `NEON` 4-lane, plus scalar fallback)
//! and an adaptive dynamic-lane async batcher with a zero-wait single-request fast path.
//!
//! Design goals:
//! - Zero external C / assembly dependencies (`deny.toml`-clean, builds on Linux & Windows MSVC).
//! - Bit-exact RFC 1321 MD5 matching `md-5` across all lengths and mixed-length batches.
//! - Zero single-request (`c=1`) latency overhead: when no other PUT is concurrently reading
//!   or hashing, bypasses locks, channels, and yields to invoke `md5::Md5` directly.
//! - Cooperative dynamic lane joining: works on both 1-core and multi-core Tokio runtimes
//!   without dedicated busy-polling threads or fixed artificial delay timers.

use bytes::Bytes;
use md5::{Digest, Md5};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::oneshot;

/// RFC 1321 MD5 initial state `[A, B, C, D]`.
const MD5_INIT: [u32; 4] = [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];

/// MD5 digest of the empty byte slice `b""`.
const EMPTY_MD5: [u8; 16] = [
    0xd4, 0x1d, 0x8c, 0xd9, 0x8f, 0x00, 0xb2, 0x04,
    0xe9, 0x80, 0x09, 0x98, 0xec, 0xf8, 0x42, 0x7e,
];

/// Maximum SIMD lanes supported by any backend (AVX-512F = 16).
const MAX_LANES_CAP: usize = 16;

/// Default minimum payload size (bytes) eligible for multi-buffer SIMD batching.
/// Very tiny payloads (< 4 KiB) hash in < 6 us in L1 cache, where cross-task
/// coordination would cost more than scalar MD5.
pub const DEFAULT_MIN_BATCH_BYTES: usize = 4096;

/// Default blocks compressed per slice before polling for newly arrived lanes
/// (512 blocks = 32 KiB, ~50 us per slice).
pub const DEFAULT_SLICE_BLOCKS: usize = 512;

/// Static zeroed block pointed to by inactive lanes in partial SIMD batches so
/// every SIMD load reads valid, initialized memory.
static DUMMY_ZERO_BLOCK: [u8; 64] = [0u8; 64];

/// RFC 1321 round constants `floor(2^32 * abs(sin(i + 1)))`.
const K: [u32; 64] = [
    0xd76a_a478, 0xe8c7_b756, 0x2420_70db, 0xc1bd_ceee,
    0xf57c_0faf, 0x4787_c62a, 0xa830_4613, 0xfd46_9501,
    0x6980_98d8, 0x8b44_f7af, 0xffff_5bb1, 0x895c_d7be,
    0x6b90_1122, 0xfd98_7193, 0xa679_438e, 0x49b4_0821,
    0xf61e_2562, 0xc040_b340, 0x265e_5a51, 0xe9b6_c7aa,
    0xd62f_105d, 0x0244_1453, 0xd8a1_e681, 0xe7d3_fbc8,
    0x21e1_cde6, 0xc337_07d6, 0xf4d5_0d87, 0x455a_14ed,
    0xa9e3_e905, 0xfcef_a3f8, 0x676f_02d9, 0x8d2a_4c8a,
    0xfffa_3942, 0x8771_f681, 0x6d9d_6122, 0xfde5_380c,
    0xa4be_ea44, 0x4bde_cfa9, 0xf6bb_4b60, 0xbebf_bc70,
    0x289b_7ec6, 0xeaa1_27fa, 0xd4ef_3085, 0x0488_1d05,
    0xd9d4_d039, 0xe6db_99e5, 0x1fa2_7cf8, 0xc4ac_5665,
    0xf429_2244, 0x432a_ff97, 0xab94_23a7, 0xfc93_a039,
    0x655b_59c3, 0x8f0c_cc92, 0xffef_f47d, 0x8584_5dd1,
    0x6fa8_7e4f, 0xfe2c_e6e0, 0xa301_4314, 0x4e08_11a1,
    0xf753_7e82, 0xbd3a_f235, 0x2ad7_d2bb, 0xeb86_d391,
];

/// Available MD5 multi-buffer execution backends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimdBackend {
    Scalar,
    Sse2,
    Avx2,
    Avx512Vl4,
    Avx512Vl8,
    Avx512F16,
    Neon,
}

impl SimdBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scalar => "scalar",
            Self::Sse2 => "sse2",
            Self::Avx2 => "avx2",
            Self::Avx512Vl4 => "avx512vl4",
            Self::Avx512Vl8 => "avx512vl8",
            Self::Avx512F16 => "avx512f16",
            Self::Neon => "neon",
        }
    }

    pub const fn max_lanes(self) -> usize {
        match self {
            Self::Scalar => 1,
            Self::Sse2 | Self::Avx512Vl4 | Self::Neon => 4,
            Self::Avx2 | Self::Avx512Vl8 => 8,
            Self::Avx512F16 => 16,
        }
    }
}

/// Snapshot of runtime batching counters for observability and mechanism verification.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SimdMd5Stats {
    pub backend: &'static str,
    pub max_lanes: usize,
    pub scalar_jobs: u64,
    pub simd_jobs: u64,
    pub simd_batches: u64,
    pub simd_batch_lanes_sum: u64,
    pub simd_blocks: u64,
    pub simd_batches_4: u64,
    pub simd_batches_8: u64,
    pub simd_batches_16: u64,
}

/// Runtime CPU capability flags cached once at startup.
#[derive(Debug, Clone, Copy)]
struct CpuCaps {
    has_sse2: bool,
    has_avx2: bool,
    has_avx512f: bool,
    has_avx512vl: bool,
    has_neon: bool,
}

impl CpuCaps {
    fn detect() -> Self {
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        {
            Self {
                has_sse2: is_x86_feature_detected!("sse2"),
                has_avx2: is_x86_feature_detected!("avx2"),
                has_avx512f: is_x86_feature_detected!("avx512f"),
                has_avx512vl: is_x86_feature_detected!("avx512vl"),
                has_neon: false,
            }
        }
        #[cfg(all(target_arch = "aarch64", not(miri)))]
        {
            Self {
                has_sse2: false,
                has_avx2: false,
                has_avx512f: false,
                has_avx512vl: false,
                has_neon: std::arch::is_aarch64_feature_detected!("neon"),
            }
        }
        #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
        {
            Self {
                has_sse2: false,
                has_avx2: false,
                has_avx512f: false,
                has_avx512vl: false,
                has_neon: false,
            }
        }
    }

    fn best_backend(self) -> SimdBackend {
        if self.has_avx2 && self.has_avx512f {
            SimdBackend::Avx512F16
        } else if self.has_avx2 {
            SimdBackend::Avx2
        } else if self.has_sse2 {
            SimdBackend::Sse2
        } else if self.has_neon {
            SimdBackend::Neon
        } else {
            SimdBackend::Scalar
        }
    }

    /// Selects the optimal backend for `active_lanes` (never wasting 512-bit execution
    /// on <= 8 lanes when narrower AVX-512VL / AVX2 / SSE2 kernels fit).
    fn backend_for_lanes(self, active_lanes: usize) -> SimdBackend {
        if active_lanes <= 1 {
            return SimdBackend::Scalar;
        }
        if active_lanes <= 4 {
            if self.has_avx512f && self.has_avx512vl {
                return SimdBackend::Avx512Vl4;
            }
            if self.has_sse2 {
                return SimdBackend::Sse2;
            }
            if self.has_neon {
                return SimdBackend::Neon;
            }
            return SimdBackend::Scalar;
        }
        if active_lanes <= 8 {
            if self.has_avx2 && self.has_avx512f && self.has_avx512vl {
                return SimdBackend::Avx512Vl8;
            }
            if self.has_avx2 {
                return SimdBackend::Avx2;
            }
            if self.has_sse2 {
                return SimdBackend::Sse2;
            }
            if self.has_neon {
                return SimdBackend::Neon;
            }
            return SimdBackend::Scalar;
        }
        if self.has_avx2 && self.has_avx512f {
            SimdBackend::Avx512F16
        } else if self.has_avx2 {
            SimdBackend::Avx2
        } else if self.has_sse2 {
            SimdBackend::Sse2
        } else if self.has_neon {
            SimdBackend::Neon
        } else {
            SimdBackend::Scalar
        }
    }

    /// Returns `true` iff the host CPU supports every target feature required by `backend`.
    fn supports(self, backend: SimdBackend) -> bool {
        match backend {
            SimdBackend::Scalar => true,
            SimdBackend::Sse2 => self.has_sse2,
            SimdBackend::Avx2 => self.has_avx2,
            SimdBackend::Avx512Vl4 => self.has_avx512f && self.has_avx512vl,
            SimdBackend::Avx512Vl8 => self.has_avx2 && self.has_avx512f && self.has_avx512vl,
            SimdBackend::Avx512F16 => self.has_avx2 && self.has_avx512f,
            SimdBackend::Neon => self.has_neon,
        }
    }
}

/// Lists every backend supported by the current CPU (used for exhaustive differential testing).
pub fn available_backends() -> Vec<SimdBackend> {
    let caps = CpuCaps::detect();
    let mut out = vec![SimdBackend::Scalar];
    if caps.has_sse2 {
        out.push(SimdBackend::Sse2);
    }
    if caps.has_avx2 {
        out.push(SimdBackend::Avx2);
    }
    if caps.has_avx512f && caps.has_avx512vl {
        out.push(SimdBackend::Avx512Vl4);
        if caps.has_avx2 {
            out.push(SimdBackend::Avx512Vl8);
        }
    }
    if caps.has_avx2 && caps.has_avx512f {
        out.push(SimdBackend::Avx512F16);
    }
    if caps.has_neon {
        out.push(SimdBackend::Neon);
    }
    out
}

/// Returns the widest multi-buffer SIMD backend supported on this CPU.
pub fn detect_best_backend() -> SimdBackend {
    CpuCaps::detect().best_backend()
}

#[inline]
fn md5_scalar_crate(data: &[u8]) -> [u8; 16] {
    if data.is_empty() {
        return EMPTY_MD5;
    }
    let mut h = Md5::new();
    h.update(data);
    h.finalize().into()
}

// ---------------------------------------------------------------------------
// Scalar single-lane MD5 block compressor (portable fallback + mid-stream finish)
// ---------------------------------------------------------------------------

#[inline(always)]
fn compress_blocks_scalar_1(state: &mut [u32; 4], mut ptr: *const u8, num_blocks: usize) {
    let mut a = state[0];
    let mut b = state[1];
    let mut c = state[2];
    let mut d = state[3];

    for _ in 0..num_blocks {
        let mut m = [0u32; 16];
        // SAFETY: caller guarantees `ptr` points to `num_blocks * 64` valid bytes.
        let block = unsafe { std::slice::from_raw_parts(ptr, 64) };
        for i in 0..16 {
            let off = i * 4;
            m[i] = u32::from_le_bytes([block[off], block[off + 1], block[off + 2], block[off + 3]]);
        }
        ptr = unsafe { ptr.add(64) };

        let (aa, bb, cc, dd) = (a, b, c, d);

        macro_rules! r1 {
            ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                let f = ($b & $c) | (!$b & $d);
                $a = $b.wrapping_add($a.wrapping_add(f).wrapping_add(m[$g]).wrapping_add(K[$k]).rotate_left($s));
            };
        }
        macro_rules! r2 {
            ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                let f = ($d & $b) | (!$d & $c);
                $a = $b.wrapping_add($a.wrapping_add(f).wrapping_add(m[$g]).wrapping_add(K[$k]).rotate_left($s));
            };
        }
        macro_rules! r3 {
            ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                let f = $b ^ $c ^ $d;
                $a = $b.wrapping_add($a.wrapping_add(f).wrapping_add(m[$g]).wrapping_add(K[$k]).rotate_left($s));
            };
        }
        macro_rules! r4 {
            ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                let f = $c ^ ($b | !$d);
                $a = $b.wrapping_add($a.wrapping_add(f).wrapping_add(m[$g]).wrapping_add(K[$k]).rotate_left($s));
            };
        }

        // Round 1
        r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
        r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
        r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
        r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);
        // Round 2
        r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
        r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
        r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
        r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);
        // Round 3
        r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
        r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
        r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
        r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);
        // Round 4
        r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
        r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
        r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
        r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

        a = a.wrapping_add(aa);
        b = b.wrapping_add(bb);
        c = c.wrapping_add(cc);
        d = d.wrapping_add(dd);
    }

    state[0] = a;
    state[1] = b;
    state[2] = c;
    state[3] = d;
}

// ---------------------------------------------------------------------------
// x86_64 SIMD multi-buffer MD5 kernels: SSE2 (4), AVX2 (8), AVX-512VL (4, 8), AVX-512F (16)
// ---------------------------------------------------------------------------

#[cfg(all(target_arch = "x86_64", not(miri)))]
mod x86_kernels {
    use super::K;
    use std::arch::x86_64::*;

    /// 4-lane SSE2 MD5 compressor (128-bit `__m128i`).
    #[target_feature(enable = "sse2")]
    pub unsafe fn compress_blocks_sse2_4(
        states: &mut [[u32; 4]; 4],
        mut ptrs: [*const u8; 4],
        num_blocks: usize,
    ) {
        let mut sa = [states[0][0], states[1][0], states[2][0], states[3][0]];
        let mut sb = [states[0][1], states[1][1], states[2][1], states[3][1]];
        let mut sc = [states[0][2], states[1][2], states[2][2], states[3][2]];
        let mut sd = [states[0][3], states[1][3], states[2][3], states[3][3]];

        let mut a = _mm_loadu_si128(sa.as_ptr() as *const __m128i);
        let mut b = _mm_loadu_si128(sb.as_ptr() as *const __m128i);
        let mut c = _mm_loadu_si128(sc.as_ptr() as *const __m128i);
        let mut d = _mm_loadu_si128(sd.as_ptr() as *const __m128i);
        let ones = _mm_set1_epi32(-1);

        for _ in 0..num_blocks {
            // Load and 4x4 transpose 16 u32 words across 4 lanes.
            let mut m = [_mm_setzero_si128(); 16];
            for group in 0..4 {
                let byte_off = group * 16;
                let r0 = _mm_loadu_si128(ptrs[0].add(byte_off) as *const __m128i);
                let r1 = _mm_loadu_si128(ptrs[1].add(byte_off) as *const __m128i);
                let r2 = _mm_loadu_si128(ptrs[2].add(byte_off) as *const __m128i);
                let r3 = _mm_loadu_si128(ptrs[3].add(byte_off) as *const __m128i);

                let t0 = _mm_unpacklo_epi32(r0, r1);
                let t1 = _mm_unpackhi_epi32(r0, r1);
                let t2 = _mm_unpacklo_epi32(r2, r3);
                let t3 = _mm_unpackhi_epi32(r2, r3);

                let w = group * 4;
                m[w] = _mm_unpacklo_epi64(t0, t2);
                m[w + 1] = _mm_unpackhi_epi64(t0, t2);
                m[w + 2] = _mm_unpacklo_epi64(t1, t3);
                m[w + 3] = _mm_unpackhi_epi64(t1, t3);
            }
            for p in &mut ptrs {
                *p = p.add(64);
            }

            let (aa, bb, cc, dd) = (a, b, c, d);

            macro_rules! rotl128 {
                ($x:expr, $s:expr) => {
                    _mm_or_si128(_mm_slli_epi32::<$s>($x), _mm_srli_epi32::<{ 32 - $s }>($x))
                };
            }
            macro_rules! r1 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_or_si128(_mm_and_si128($b, $c), _mm_andnot_si128($b, $d));
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, rotl128!(t, $s));
                };
            }
            macro_rules! r2 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_or_si128(_mm_and_si128($d, $b), _mm_andnot_si128($d, $c));
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, rotl128!(t, $s));
                };
            }
            macro_rules! r3 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_xor_si128($b, _mm_xor_si128($c, $d));
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, rotl128!(t, $s));
                };
            }
            macro_rules! r4 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let not_d = _mm_xor_si128($d, ones);
                    let f = _mm_xor_si128($c, _mm_or_si128($b, not_d));
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, rotl128!(t, $s));
                };
            }

            r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
            r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
            r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
            r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);

            r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
            r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
            r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
            r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);

            r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
            r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
            r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
            r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);

            r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
            r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
            r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
            r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

            a = _mm_add_epi32(a, aa);
            b = _mm_add_epi32(b, bb);
            c = _mm_add_epi32(c, cc);
            d = _mm_add_epi32(d, dd);
        }

        _mm_storeu_si128(sa.as_mut_ptr() as *mut __m128i, a);
        _mm_storeu_si128(sb.as_mut_ptr() as *mut __m128i, b);
        _mm_storeu_si128(sc.as_mut_ptr() as *mut __m128i, c);
        _mm_storeu_si128(sd.as_mut_ptr() as *mut __m128i, d);
        for i in 0..4 {
            states[i] = [sa[i], sb[i], sc[i], sd[i]];
        }
    }

    /// 8-lane AVX2 MD5 compressor (256-bit `__m256i`).
    #[target_feature(enable = "avx2")]
    pub unsafe fn compress_blocks_avx2_8(
        states: &mut [[u32; 4]; 8],
        mut ptrs: [*const u8; 8],
        num_blocks: usize,
    ) {
        let mut sa = [0u32; 8];
        let mut sb = [0u32; 8];
        let mut sc = [0u32; 8];
        let mut sd = [0u32; 8];
        for i in 0..8 {
            sa[i] = states[i][0];
            sb[i] = states[i][1];
            sc[i] = states[i][2];
            sd[i] = states[i][3];
        }

        let mut a = _mm256_loadu_si256(sa.as_ptr() as *const __m256i);
        let mut b = _mm256_loadu_si256(sb.as_ptr() as *const __m256i);
        let mut c = _mm256_loadu_si256(sc.as_ptr() as *const __m256i);
        let mut d = _mm256_loadu_si256(sd.as_ptr() as *const __m256i);
        let ones = _mm256_set1_epi32(-1);

        for _ in 0..num_blocks {
            // Dual in-lane 4x4 transpose across lanes [0..3 | 4..7].
            let mut m = [_mm256_setzero_si256(); 16];
            for group in 0..4 {
                let byte_off = group * 16;
                let load_pair = |lo_p: *const u8, hi_p: *const u8| -> __m256i {
                    let lo = _mm_loadu_si128(lo_p.add(byte_off) as *const __m128i);
                    let hi = _mm_loadu_si128(hi_p.add(byte_off) as *const __m128i);
                    _mm256_inserti128_si256::<1>(_mm256_castsi128_si256(lo), hi)
                };
                let r0 = load_pair(ptrs[0], ptrs[4]);
                let r1 = load_pair(ptrs[1], ptrs[5]);
                let r2 = load_pair(ptrs[2], ptrs[6]);
                let r3 = load_pair(ptrs[3], ptrs[7]);

                let t0 = _mm256_unpacklo_epi32(r0, r1);
                let t1 = _mm256_unpackhi_epi32(r0, r1);
                let t2 = _mm256_unpacklo_epi32(r2, r3);
                let t3 = _mm256_unpackhi_epi32(r2, r3);

                let w = group * 4;
                m[w] = _mm256_unpacklo_epi64(t0, t2);
                m[w + 1] = _mm256_unpackhi_epi64(t0, t2);
                m[w + 2] = _mm256_unpacklo_epi64(t1, t3);
                m[w + 3] = _mm256_unpackhi_epi64(t1, t3);
            }
            for p in &mut ptrs {
                *p = p.add(64);
            }

            let (aa, bb, cc, dd) = (a, b, c, d);

            macro_rules! rotl256 {
                ($x:expr, $s:expr) => {
                    _mm256_or_si256(_mm256_slli_epi32::<$s>($x), _mm256_srli_epi32::<{ 32 - $s }>($x))
                };
            }
            macro_rules! r1 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_or_si256(_mm256_and_si256($b, $c), _mm256_andnot_si256($b, $d));
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, rotl256!(t, $s));
                };
            }
            macro_rules! r2 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_or_si256(_mm256_and_si256($d, $b), _mm256_andnot_si256($d, $c));
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, rotl256!(t, $s));
                };
            }
            macro_rules! r3 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_xor_si256($b, _mm256_xor_si256($c, $d));
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, rotl256!(t, $s));
                };
            }
            macro_rules! r4 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let not_d = _mm256_xor_si256($d, ones);
                    let f = _mm256_xor_si256($c, _mm256_or_si256($b, not_d));
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, rotl256!(t, $s));
                };
            }

            r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
            r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
            r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
            r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);

            r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
            r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
            r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
            r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);

            r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
            r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
            r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
            r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);

            r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
            r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
            r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
            r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

            a = _mm256_add_epi32(a, aa);
            b = _mm256_add_epi32(b, bb);
            c = _mm256_add_epi32(c, cc);
            d = _mm256_add_epi32(d, dd);
        }

        _mm256_storeu_si256(sa.as_mut_ptr() as *mut __m256i, a);
        _mm256_storeu_si256(sb.as_mut_ptr() as *mut __m256i, b);
        _mm256_storeu_si256(sc.as_mut_ptr() as *mut __m256i, c);
        _mm256_storeu_si256(sd.as_mut_ptr() as *mut __m256i, d);
        for i in 0..8 {
            states[i] = [sa[i], sb[i], sc[i], sd[i]];
        }
    }

    /// 4-lane AVX-512VL MD5 compressor (128-bit `vpternlogd` + `vprold`, 4-cycle critical path).
    #[target_feature(enable = "avx512f,avx512vl")]
    pub unsafe fn compress_blocks_avx512vl_4(
        states: &mut [[u32; 4]; 4],
        mut ptrs: [*const u8; 4],
        num_blocks: usize,
    ) {
        let mut sa = [states[0][0], states[1][0], states[2][0], states[3][0]];
        let mut sb = [states[0][1], states[1][1], states[2][1], states[3][1]];
        let mut sc = [states[0][2], states[1][2], states[2][2], states[3][2]];
        let mut sd = [states[0][3], states[1][3], states[2][3], states[3][3]];

        let mut a = _mm_loadu_si128(sa.as_ptr() as *const __m128i);
        let mut b = _mm_loadu_si128(sb.as_ptr() as *const __m128i);
        let mut c = _mm_loadu_si128(sc.as_ptr() as *const __m128i);
        let mut d = _mm_loadu_si128(sd.as_ptr() as *const __m128i);

        for _ in 0..num_blocks {
            let mut m = [_mm_setzero_si128(); 16];
            for group in 0..4 {
                let byte_off = group * 16;
                let r0 = _mm_loadu_si128(ptrs[0].add(byte_off) as *const __m128i);
                let r1 = _mm_loadu_si128(ptrs[1].add(byte_off) as *const __m128i);
                let r2 = _mm_loadu_si128(ptrs[2].add(byte_off) as *const __m128i);
                let r3 = _mm_loadu_si128(ptrs[3].add(byte_off) as *const __m128i);

                let t0 = _mm_unpacklo_epi32(r0, r1);
                let t1 = _mm_unpackhi_epi32(r0, r1);
                let t2 = _mm_unpacklo_epi32(r2, r3);
                let t3 = _mm_unpackhi_epi32(r2, r3);

                let w = group * 4;
                m[w] = _mm_unpacklo_epi64(t0, t2);
                m[w + 1] = _mm_unpackhi_epi64(t0, t2);
                m[w + 2] = _mm_unpacklo_epi64(t1, t3);
                m[w + 3] = _mm_unpackhi_epi64(t1, t3);
            }
            for p in &mut ptrs {
                *p = p.add(64);
            }

            let (aa, bb, cc, dd) = (a, b, c, d);

            macro_rules! r1 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_ternarylogic_epi32::<0xCA>($b, $c, $d);
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, _mm_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r2 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_ternarylogic_epi32::<0xCA>($d, $b, $c);
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, _mm_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r3 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_ternarylogic_epi32::<0x96>($b, $c, $d);
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, _mm_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r4 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm_add_epi32(_mm_add_epi32($a, m[$g]), _mm_set1_epi32(K[$k] as i32));
                    let f = _mm_ternarylogic_epi32::<0x39>($b, $c, $d);
                    let t = _mm_add_epi32(pre, f);
                    $a = _mm_add_epi32($b, _mm_rol_epi32::<$s>(t));
                };
            }

            r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
            r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
            r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
            r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);

            r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
            r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
            r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
            r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);

            r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
            r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
            r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
            r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);

            r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
            r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
            r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
            r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

            a = _mm_add_epi32(a, aa);
            b = _mm_add_epi32(b, bb);
            c = _mm_add_epi32(c, cc);
            d = _mm_add_epi32(d, dd);
        }

        _mm_storeu_si128(sa.as_mut_ptr() as *mut __m128i, a);
        _mm_storeu_si128(sb.as_mut_ptr() as *mut __m128i, b);
        _mm_storeu_si128(sc.as_mut_ptr() as *mut __m128i, c);
        _mm_storeu_si128(sd.as_mut_ptr() as *mut __m128i, d);
        for i in 0..4 {
            states[i] = [sa[i], sb[i], sc[i], sd[i]];
        }
    }

    /// 8-lane AVX-512VL MD5 compressor (256-bit `vpternlogd` + `vprold`, 4-cycle critical path).
    #[target_feature(enable = "avx2,avx512f,avx512vl")]
    pub unsafe fn compress_blocks_avx512vl_8(
        states: &mut [[u32; 4]; 8],
        mut ptrs: [*const u8; 8],
        num_blocks: usize,
    ) {
        let mut sa = [0u32; 8];
        let mut sb = [0u32; 8];
        let mut sc = [0u32; 8];
        let mut sd = [0u32; 8];
        for i in 0..8 {
            sa[i] = states[i][0];
            sb[i] = states[i][1];
            sc[i] = states[i][2];
            sd[i] = states[i][3];
        }

        let mut a = _mm256_loadu_si256(sa.as_ptr() as *const __m256i);
        let mut b = _mm256_loadu_si256(sb.as_ptr() as *const __m256i);
        let mut c = _mm256_loadu_si256(sc.as_ptr() as *const __m256i);
        let mut d = _mm256_loadu_si256(sd.as_ptr() as *const __m256i);

        for _ in 0..num_blocks {
            let mut m = [_mm256_setzero_si256(); 16];
            for group in 0..4 {
                let byte_off = group * 16;
                let load_pair = |lo_p: *const u8, hi_p: *const u8| -> __m256i {
                    let lo = _mm_loadu_si128(lo_p.add(byte_off) as *const __m128i);
                    let hi = _mm_loadu_si128(hi_p.add(byte_off) as *const __m128i);
                    _mm256_inserti128_si256::<1>(_mm256_castsi128_si256(lo), hi)
                };
                let r0 = load_pair(ptrs[0], ptrs[4]);
                let r1 = load_pair(ptrs[1], ptrs[5]);
                let r2 = load_pair(ptrs[2], ptrs[6]);
                let r3 = load_pair(ptrs[3], ptrs[7]);

                let t0 = _mm256_unpacklo_epi32(r0, r1);
                let t1 = _mm256_unpackhi_epi32(r0, r1);
                let t2 = _mm256_unpacklo_epi32(r2, r3);
                let t3 = _mm256_unpackhi_epi32(r2, r3);

                let w = group * 4;
                m[w] = _mm256_unpacklo_epi64(t0, t2);
                m[w + 1] = _mm256_unpackhi_epi64(t0, t2);
                m[w + 2] = _mm256_unpacklo_epi64(t1, t3);
                m[w + 3] = _mm256_unpackhi_epi64(t1, t3);
            }
            for p in &mut ptrs {
                *p = p.add(64);
            }

            let (aa, bb, cc, dd) = (a, b, c, d);

            macro_rules! r1 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_ternarylogic_epi32::<0xCA>($b, $c, $d);
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, _mm256_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r2 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_ternarylogic_epi32::<0xCA>($d, $b, $c);
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, _mm256_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r3 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_ternarylogic_epi32::<0x96>($b, $c, $d);
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, _mm256_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r4 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm256_add_epi32(_mm256_add_epi32($a, m[$g]), _mm256_set1_epi32(K[$k] as i32));
                    let f = _mm256_ternarylogic_epi32::<0x39>($b, $c, $d);
                    let t = _mm256_add_epi32(pre, f);
                    $a = _mm256_add_epi32($b, _mm256_rol_epi32::<$s>(t));
                };
            }

            r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
            r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
            r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
            r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);

            r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
            r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
            r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
            r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);

            r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
            r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
            r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
            r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);

            r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
            r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
            r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
            r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

            a = _mm256_add_epi32(a, aa);
            b = _mm256_add_epi32(b, bb);
            c = _mm256_add_epi32(c, cc);
            d = _mm256_add_epi32(d, dd);
        }

        _mm256_storeu_si256(sa.as_mut_ptr() as *mut __m256i, a);
        _mm256_storeu_si256(sb.as_mut_ptr() as *mut __m256i, b);
        _mm256_storeu_si256(sc.as_mut_ptr() as *mut __m256i, c);
        _mm256_storeu_si256(sd.as_mut_ptr() as *mut __m256i, d);
        for i in 0..8 {
            states[i] = [sa[i], sb[i], sc[i], sd[i]];
        }
    }

    /// 16-lane AVX-512F MD5 compressor (512-bit `vpternlogd` + `vprold`, 4-cycle critical path).
    #[target_feature(enable = "avx2,avx512f")]
    pub unsafe fn compress_blocks_avx512f_16(
        states: &mut [[u32; 4]; 16],
        mut ptrs: [*const u8; 16],
        num_blocks: usize,
    ) {
        let mut sa = [0u32; 16];
        let mut sb = [0u32; 16];
        let mut sc = [0u32; 16];
        let mut sd = [0u32; 16];
        for i in 0..16 {
            sa[i] = states[i][0];
            sb[i] = states[i][1];
            sc[i] = states[i][2];
            sd[i] = states[i][3];
        }

        let mut a = _mm512_loadu_si512(sa.as_ptr() as *const __m512i);
        let mut b = _mm512_loadu_si512(sb.as_ptr() as *const __m512i);
        let mut c = _mm512_loadu_si512(sc.as_ptr() as *const __m512i);
        let mut d = _mm512_loadu_si512(sd.as_ptr() as *const __m512i);

        for _ in 0..num_blocks {
            // Quad in-lane 4x4 transpose across lanes [0..3 | 4..7 | 8..11 | 12..15].
            let mut m = [_mm512_setzero_si512(); 16];
            for group in 0..4 {
                let byte_off = group * 16;
                let load_quad = |p0: *const u8, p4: *const u8, p8: *const u8, p12: *const u8| -> __m512i {
                    let lo = _mm256_inserti128_si256::<1>(
                        _mm256_castsi128_si256(_mm_loadu_si128(p0.add(byte_off) as *const __m128i)),
                        _mm_loadu_si128(p4.add(byte_off) as *const __m128i),
                    );
                    let hi = _mm256_inserti128_si256::<1>(
                        _mm256_castsi128_si256(_mm_loadu_si128(p8.add(byte_off) as *const __m128i)),
                        _mm_loadu_si128(p12.add(byte_off) as *const __m128i),
                    );
                    _mm512_inserti64x4::<1>(_mm512_castsi256_si512(lo), hi)
                };
                let r0 = load_quad(ptrs[0], ptrs[4], ptrs[8], ptrs[12]);
                let r1 = load_quad(ptrs[1], ptrs[5], ptrs[9], ptrs[13]);
                let r2 = load_quad(ptrs[2], ptrs[6], ptrs[10], ptrs[14]);
                let r3 = load_quad(ptrs[3], ptrs[7], ptrs[11], ptrs[15]);

                let t0 = _mm512_unpacklo_epi32(r0, r1);
                let t1 = _mm512_unpackhi_epi32(r0, r1);
                let t2 = _mm512_unpacklo_epi32(r2, r3);
                let t3 = _mm512_unpackhi_epi32(r2, r3);

                let w = group * 4;
                m[w] = _mm512_unpacklo_epi64(t0, t2);
                m[w + 1] = _mm512_unpackhi_epi64(t0, t2);
                m[w + 2] = _mm512_unpacklo_epi64(t1, t3);
                m[w + 3] = _mm512_unpackhi_epi64(t1, t3);
            }
            for p in &mut ptrs {
                *p = p.add(64);
            }

            let (aa, bb, cc, dd) = (a, b, c, d);

            macro_rules! r1 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm512_add_epi32(_mm512_add_epi32($a, m[$g]), _mm512_set1_epi32(K[$k] as i32));
                    let f = _mm512_ternarylogic_epi32::<0xCA>($b, $c, $d);
                    let t = _mm512_add_epi32(pre, f);
                    $a = _mm512_add_epi32($b, _mm512_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r2 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm512_add_epi32(_mm512_add_epi32($a, m[$g]), _mm512_set1_epi32(K[$k] as i32));
                    let f = _mm512_ternarylogic_epi32::<0xCA>($d, $b, $c);
                    let t = _mm512_add_epi32(pre, f);
                    $a = _mm512_add_epi32($b, _mm512_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r3 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm512_add_epi32(_mm512_add_epi32($a, m[$g]), _mm512_set1_epi32(K[$k] as i32));
                    let f = _mm512_ternarylogic_epi32::<0x96>($b, $c, $d);
                    let t = _mm512_add_epi32(pre, f);
                    $a = _mm512_add_epi32($b, _mm512_rol_epi32::<$s>(t));
                };
            }
            macro_rules! r4 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = _mm512_add_epi32(_mm512_add_epi32($a, m[$g]), _mm512_set1_epi32(K[$k] as i32));
                    let f = _mm512_ternarylogic_epi32::<0x39>($b, $c, $d);
                    let t = _mm512_add_epi32(pre, f);
                    $a = _mm512_add_epi32($b, _mm512_rol_epi32::<$s>(t));
                };
            }

            r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
            r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
            r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
            r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);

            r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
            r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
            r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
            r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);

            r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
            r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
            r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
            r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);

            r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
            r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
            r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
            r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

            a = _mm512_add_epi32(a, aa);
            b = _mm512_add_epi32(b, bb);
            c = _mm512_add_epi32(c, cc);
            d = _mm512_add_epi32(d, dd);
        }

        _mm512_storeu_si512(sa.as_mut_ptr() as *mut __m512i, a);
        _mm512_storeu_si512(sb.as_mut_ptr() as *mut __m512i, b);
        _mm512_storeu_si512(sc.as_mut_ptr() as *mut __m512i, c);
        _mm512_storeu_si512(sd.as_mut_ptr() as *mut __m512i, d);
        for i in 0..16 {
            states[i] = [sa[i], sb[i], sc[i], sd[i]];
        }
    }
}

// ---------------------------------------------------------------------------
// aarch64 NEON 4-lane multi-buffer MD5 kernel
// ---------------------------------------------------------------------------

#[cfg(all(target_arch = "aarch64", not(miri)))]
mod neon_kernels {
    use super::K;
    use std::arch::aarch64::*;

    /// 4-lane ARM NEON MD5 compressor (`uint32x4_t`).
    #[target_feature(enable = "neon")]
    pub unsafe fn compress_blocks_neon_4(
        states: &mut [[u32; 4]; 4],
        mut ptrs: [*const u8; 4],
        num_blocks: usize,
    ) {
        let mut sa = [states[0][0], states[1][0], states[2][0], states[3][0]];
        let mut sb = [states[0][1], states[1][1], states[2][1], states[3][1]];
        let mut sc = [states[0][2], states[1][2], states[2][2], states[3][2]];
        let mut sd = [states[0][3], states[1][3], states[2][3], states[3][3]];

        let mut a = vld1q_u32(sa.as_ptr());
        let mut b = vld1q_u32(sb.as_ptr());
        let mut c = vld1q_u32(sc.as_ptr());
        let mut d = vld1q_u32(sd.as_ptr());

        for _ in 0..num_blocks {
            let mut m = [vdupq_n_u32(0); 16];
            for group in 0..4 {
                let byte_off = group * 16;
                let r0 = vreinterpretq_u32_u8(vld1q_u8(ptrs[0].add(byte_off)));
                let r1 = vreinterpretq_u32_u8(vld1q_u8(ptrs[1].add(byte_off)));
                let r2 = vreinterpretq_u32_u8(vld1q_u8(ptrs[2].add(byte_off)));
                let r3 = vreinterpretq_u32_u8(vld1q_u8(ptrs[3].add(byte_off)));

                let t0 = vzip1q_u32(r0, r1);
                let t1 = vzip2q_u32(r0, r1);
                let t2 = vzip1q_u32(r2, r3);
                let t3 = vzip2q_u32(r2, r3);

                let w = group * 4;
                m[w] = vreinterpretq_u32_u64(vzip1q_u64(vreinterpretq_u64_u32(t0), vreinterpretq_u64_u32(t2)));
                m[w + 1] = vreinterpretq_u32_u64(vzip2q_u64(vreinterpretq_u64_u32(t0), vreinterpretq_u64_u32(t2)));
                m[w + 2] = vreinterpretq_u32_u64(vzip1q_u64(vreinterpretq_u64_u32(t1), vreinterpretq_u64_u32(t3)));
                m[w + 3] = vreinterpretq_u32_u64(vzip2q_u64(vreinterpretq_u64_u32(t1), vreinterpretq_u64_u32(t3)));
            }
            for p in &mut ptrs {
                *p = p.add(64);
            }

            let (aa, bb, cc, dd) = (a, b, c, d);

            macro_rules! rotl_neon {
                ($x:expr, $s:expr) => {
                    vsliq_n_u32::<$s>(vshrq_n_u32::<{ 32 - $s }>($x), $x)
                };
            }
            macro_rules! r1 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = vaddq_u32(vaddq_u32($a, m[$g]), vdupq_n_u32(K[$k]));
                    let f = vbslq_u32($b, $c, $d);
                    let t = vaddq_u32(pre, f);
                    $a = vaddq_u32($b, rotl_neon!(t, $s));
                };
            }
            macro_rules! r2 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = vaddq_u32(vaddq_u32($a, m[$g]), vdupq_n_u32(K[$k]));
                    let f = vbslq_u32($d, $b, $c);
                    let t = vaddq_u32(pre, f);
                    $a = vaddq_u32($b, rotl_neon!(t, $s));
                };
            }
            macro_rules! r3 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = vaddq_u32(vaddq_u32($a, m[$g]), vdupq_n_u32(K[$k]));
                    let f = veorq_u32($b, veorq_u32($c, $d));
                    let t = vaddq_u32(pre, f);
                    $a = vaddq_u32($b, rotl_neon!(t, $s));
                };
            }
            macro_rules! r4 {
                ($a:ident, $b:ident, $c:ident, $d:ident, $g:expr, $s:expr, $k:expr) => {
                    let pre = vaddq_u32(vaddq_u32($a, m[$g]), vdupq_n_u32(K[$k]));
                    let f = veorq_u32($c, vornq_u32($b, $d));
                    let t = vaddq_u32(pre, f);
                    $a = vaddq_u32($b, rotl_neon!(t, $s));
                };
            }

            r1!(a, b, c, d, 0, 7, 0);   r1!(d, a, b, c, 1, 12, 1);  r1!(c, d, a, b, 2, 17, 2);  r1!(b, c, d, a, 3, 22, 3);
            r1!(a, b, c, d, 4, 7, 4);   r1!(d, a, b, c, 5, 12, 5);  r1!(c, d, a, b, 6, 17, 6);  r1!(b, c, d, a, 7, 22, 7);
            r1!(a, b, c, d, 8, 7, 8);   r1!(d, a, b, c, 9, 12, 9);  r1!(c, d, a, b, 10, 17, 10); r1!(b, c, d, a, 11, 22, 11);
            r1!(a, b, c, d, 12, 7, 12); r1!(d, a, b, c, 13, 12, 13); r1!(c, d, a, b, 14, 17, 14); r1!(b, c, d, a, 15, 22, 15);

            r2!(a, b, c, d, 1, 5, 16);  r2!(d, a, b, c, 6, 9, 17);  r2!(c, d, a, b, 11, 14, 18); r2!(b, c, d, a, 0, 20, 19);
            r2!(a, b, c, d, 5, 5, 20);  r2!(d, a, b, c, 10, 9, 21); r2!(c, d, a, b, 15, 14, 22); r2!(b, c, d, a, 4, 20, 23);
            r2!(a, b, c, d, 9, 5, 24);  r2!(d, a, b, c, 14, 9, 25); r2!(c, d, a, b, 3, 14, 26);  r2!(b, c, d, a, 8, 20, 27);
            r2!(a, b, c, d, 13, 5, 28); r2!(d, a, b, c, 2, 9, 29);  r2!(c, d, a, b, 7, 14, 30);  r2!(b, c, d, a, 12, 20, 31);

            r3!(a, b, c, d, 5, 4, 32);  r3!(d, a, b, c, 8, 11, 33); r3!(c, d, a, b, 11, 16, 34); r3!(b, c, d, a, 14, 23, 35);
            r3!(a, b, c, d, 1, 4, 36);  r3!(d, a, b, c, 4, 11, 37); r3!(c, d, a, b, 7, 16, 38);  r3!(b, c, d, a, 10, 23, 39);
            r3!(a, b, c, d, 13, 4, 40); r3!(d, a, b, c, 0, 11, 41); r3!(c, d, a, b, 3, 16, 42);  r3!(b, c, d, a, 6, 23, 43);
            r3!(a, b, c, d, 9, 4, 44);  r3!(d, a, b, c, 12, 11, 45); r3!(c, d, a, b, 15, 16, 46); r3!(b, c, d, a, 2, 23, 47);

            r4!(a, b, c, d, 0, 6, 48);  r4!(d, a, b, c, 7, 10, 49); r4!(c, d, a, b, 14, 15, 50); r4!(b, c, d, a, 5, 21, 51);
            r4!(a, b, c, d, 12, 6, 52); r4!(d, a, b, c, 3, 10, 53); r4!(c, d, a, b, 10, 15, 54); r4!(b, c, d, a, 1, 21, 55);
            r4!(a, b, c, d, 8, 6, 56);  r4!(d, a, b, c, 15, 10, 57); r4!(c, d, a, b, 6, 15, 58);  r4!(b, c, d, a, 13, 21, 59);
            r4!(a, b, c, d, 4, 6, 60);  r4!(d, a, b, c, 11, 10, 61); r4!(c, d, a, b, 2, 15, 62);  r4!(b, c, d, a, 9, 21, 63);

            a = vaddq_u32(a, aa);
            b = vaddq_u32(b, bb);
            c = vaddq_u32(c, cc);
            d = vaddq_u32(d, dd);
        }

        vst1q_u32(sa.as_mut_ptr(), a);
        vst1q_u32(sb.as_mut_ptr(), b);
        vst1q_u32(sc.as_mut_ptr(), c);
        vst1q_u32(sd.as_mut_ptr(), d);
        for i in 0..4 {
            states[i] = [sa[i], sb[i], sc[i], sd[i]];
        }
    }
}

// ---------------------------------------------------------------------------
// Backend dispatch over up to 16 active lanes
// ---------------------------------------------------------------------------

/// Dispatches `num_blocks` consecutive 64-byte block compressions for `active_count`
/// lanes (packed in `states[0..active_count]` and `ptrs[0..active_count]`) using `backend`.
/// Callers must verify `CpuCaps::supports(backend)` before invoking this function;
/// every active pointer must be valid for `num_blocks * 64` readable bytes.
fn compress_lanes_with_backend(
    backend: SimdBackend,
    states: &mut [[u32; 4]; MAX_LANES_CAP],
    ptrs: &[*const u8; MAX_LANES_CAP],
    active_count: usize,
    num_blocks: usize,
) {
    debug_assert!(active_count >= 1 && active_count <= MAX_LANES_CAP);
    debug_assert!(num_blocks >= 1);
    debug_assert!(CpuCaps::detect().supports(backend));

    match backend {
        SimdBackend::Scalar => {
            for i in 0..active_count {
                compress_blocks_scalar_1(&mut states[i], ptrs[i], num_blocks);
            }
        }
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        SimdBackend::Sse2 => {
            let mut off = 0;
            while off < active_count {
                let mut s4 = [MD5_INIT; 4];
                let mut p4 = [DUMMY_ZERO_BLOCK.as_ptr(); 4];
                let n = (active_count - off).min(4);
                for j in 0..n {
                    s4[j] = states[off + j];
                    p4[j] = ptrs[off + j];
                }
                // SAFETY: caller selected Sse2 after runtime detection; every pointer is valid for `num_blocks * 64` bytes (or dummy block if inactive when `num_blocks == 1` — wait: inactive lanes MUST stay valid for `num_blocks`!).
                // Note: for inactive lanes when `num_blocks > 1`, point them to `ptrs[off]` (an active lane's valid buffer) so `p4[j].add(64)` never walks past `DUMMY_ZERO_BLOCK`!
                for j in n..4 {
                    p4[j] = p4[0];
                }
                unsafe { x86_kernels::compress_blocks_sse2_4(&mut s4, p4, num_blocks) };
                for j in 0..n {
                    states[off + j] = s4[j];
                }
                off += 4;
            }
        }
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        SimdBackend::Avx2 => {
            let mut off = 0;
            while off < active_count {
                let mut s8 = [MD5_INIT; 8];
                let mut p8 = [DUMMY_ZERO_BLOCK.as_ptr(); 8];
                let n = (active_count - off).min(8);
                for j in 0..n {
                    s8[j] = states[off + j];
                    p8[j] = ptrs[off + j];
                }
                for j in n..8 {
                    p8[j] = p8[0];
                }
                // SAFETY: caller selected Avx2 after runtime detection; all 8 pointers are valid for `num_blocks * 64` bytes.
                unsafe { x86_kernels::compress_blocks_avx2_8(&mut s8, p8, num_blocks) };
                for j in 0..n {
                    states[off + j] = s8[j];
                }
                off += 8;
            }
        }
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        SimdBackend::Avx512Vl4 => {
            let mut off = 0;
            while off < active_count {
                let mut s4 = [MD5_INIT; 4];
                let mut p4 = [DUMMY_ZERO_BLOCK.as_ptr(); 4];
                let n = (active_count - off).min(4);
                for j in 0..n {
                    s4[j] = states[off + j];
                    p4[j] = ptrs[off + j];
                }
                for j in n..4 {
                    p4[j] = p4[0];
                }
                // SAFETY: caller selected Avx512Vl4 after runtime detection; all 4 pointers are valid for `num_blocks * 64` bytes.
                unsafe { x86_kernels::compress_blocks_avx512vl_4(&mut s4, p4, num_blocks) };
                for j in 0..n {
                    states[off + j] = s4[j];
                }
                off += 4;
            }
        }
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        SimdBackend::Avx512Vl8 => {
            let mut off = 0;
            while off < active_count {
                let mut s8 = [MD5_INIT; 8];
                let mut p8 = [DUMMY_ZERO_BLOCK.as_ptr(); 8];
                let n = (active_count - off).min(8);
                for j in 0..n {
                    s8[j] = states[off + j];
                    p8[j] = ptrs[off + j];
                }
                for j in n..8 {
                    p8[j] = p8[0];
                }
                // SAFETY: caller selected Avx512Vl8 after runtime detection; all 8 pointers are valid for `num_blocks * 64` bytes.
                unsafe { x86_kernels::compress_blocks_avx512vl_8(&mut s8, p8, num_blocks) };
                for j in 0..n {
                    states[off + j] = s8[j];
                }
                off += 8;
            }
        }
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        SimdBackend::Avx512F16 => {
            let mut p16 = [ptrs[0]; 16];
            for j in 0..active_count {
                p16[j] = ptrs[j];
            }
            // SAFETY: caller selected Avx512F16 after runtime detection; all 16 pointers are valid for `num_blocks * 64` bytes.
            unsafe { x86_kernels::compress_blocks_avx512f_16(states, p16, num_blocks) };
        }
        #[cfg(all(target_arch = "aarch64", not(miri)))]
        SimdBackend::Neon => {
            let mut off = 0;
            while off < active_count {
                let mut s4 = [MD5_INIT; 4];
                let mut p4 = [DUMMY_ZERO_BLOCK.as_ptr(); 4];
                let n = (active_count - off).min(4);
                for j in 0..n {
                    s4[j] = states[off + j];
                    p4[j] = ptrs[off + j];
                }
                for j in n..4 {
                    p4[j] = p4[0];
                }
                // SAFETY: caller selected Neon after runtime detection; all 4 pointers are valid for `num_blocks * 64` bytes.
                unsafe { neon_kernels::compress_blocks_neon_4(&mut s4, p4, num_blocks) };
                for j in 0..n {
                    states[off + j] = s4[j];
                }
                off += 4;
            }
        }
        #[allow(unreachable_patterns)]
        _ => {
            for i in 0..active_count {
                compress_blocks_scalar_1(&mut states[i], ptrs[i], num_blocks);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Padding & lane-state management (borrowed slice version + owned Bytes version)
// ---------------------------------------------------------------------------

#[inline]
fn build_padding(data: &[u8]) -> (usize, [[u8; 64]; 2], u8) {
    let full_blocks = data.len() / 64;
    let rem = data.len() % 64;
    let mut tail = [[0u8; 64]; 2];
    tail[0][..rem].copy_from_slice(&data[full_blocks * 64..]);
    tail[0][rem] = 0x80;
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let tail_count = if rem < 56 {
        tail[0][56..64].copy_from_slice(&bit_len.to_le_bytes());
        1u8
    } else {
        tail[1][56..64].copy_from_slice(&bit_len.to_le_bytes());
        2u8
    };
    (full_blocks, tail, tail_count)
}

#[inline]
fn state_to_digest(state: &[u32; 4]) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&state[0].to_le_bytes());
    out[4..8].copy_from_slice(&state[1].to_le_bytes());
    out[8..12].copy_from_slice(&state[2].to_le_bytes());
    out[12..16].copy_from_slice(&state[3].to_le_bytes());
    out
}

/// Synchronous multi-buffer MD5 over arbitrary slices using the widest detected CPU backend.
pub fn hash_batch_slices(inputs: &[&[u8]]) -> Vec<[u8; 16]> {
    hash_batch_with_backend(inputs, detect_best_backend())
}

/// Synchronous multi-buffer MD5 over arbitrary slices forced to a specific `SimdBackend`.
/// Handles arbitrary mixed lengths, zero-length inputs, and dynamic lane refilling.
/// Safely falls back to `SimdBackend::Scalar` if `backend` is not supported on the host CPU.
pub fn hash_batch_with_backend(inputs: &[&[u8]], backend: SimdBackend) -> Vec<[u8; 16]> {
    if inputs.is_empty() {
        return Vec::new();
    }
    let effective = if CpuCaps::detect().supports(backend) {
        backend
    } else {
        SimdBackend::Scalar
    };
    let width = effective.max_lanes().clamp(1, MAX_LANES_CAP);
    if width == 1 || inputs.len() == 1 {
        return inputs
            .iter()
            .map(|data| {
                let (full_blocks, tail, tail_count) = build_padding(data);
                let mut st = MD5_INIT;
                if full_blocks > 0 {
                    compress_blocks_scalar_1(&mut st, data.as_ptr(), full_blocks);
                }
                for t in 0..tail_count as usize {
                    compress_blocks_scalar_1(&mut st, tail[t].as_ptr(), 1);
                }
                state_to_digest(&st)
            })
            .collect();
    }

    struct SliceLane<'a> {
        out_idx: usize,
        state: [u32; 4],
        data: &'a [u8],
        full_blocks: usize,
        tail: [[u8; 64]; 2],
        tail_count: u8,
        block_idx: usize,
    }

    impl<'a> SliceLane<'a> {
        fn new(out_idx: usize, data: &'a [u8]) -> Self {
            let (full_blocks, tail, tail_count) = build_padding(data);
            Self {
                out_idx,
                state: MD5_INIT,
                data,
                full_blocks,
                tail,
                tail_count,
                block_idx: 0,
            }
        }

        #[inline]
        fn total_blocks(&self) -> usize {
            self.full_blocks + self.tail_count as usize
        }

        #[inline]
        fn remaining_full(&self) -> usize {
            self.full_blocks.saturating_sub(self.block_idx)
        }

        #[inline]
        fn current_ptr(&self) -> *const u8 {
            if self.block_idx < self.full_blocks {
                // SAFETY: block_idx < full_blocks => (block_idx + 1) * 64 <= data.len().
                unsafe { self.data.as_ptr().add(self.block_idx * 64) }
            } else {
                self.tail[self.block_idx - self.full_blocks].as_ptr()
            }
        }
    }

    let mut results = vec![[0u8; 16]; inputs.len()];
    let mut next_input = 0usize;
    let mut lanes: [Option<SliceLane<'_>>; MAX_LANES_CAP] = std::array::from_fn(|_| None);

    loop {
        // Fill empty lanes up to `width`.
        let mut active_slots = [0usize; MAX_LANES_CAP];
        let mut active_count = 0usize;
        for slot in 0..width {
            if lanes[slot].is_none() && next_input < inputs.len() {
                lanes[slot] = Some(SliceLane::new(next_input, inputs[next_input]));
                next_input += 1;
            }
            if lanes[slot].is_some() {
                active_slots[active_count] = slot;
                active_count += 1;
            }
        }
        if active_count == 0 {
            break;
        }

        // Compute max contiguous full blocks common to every active lane.
        let mut min_full = usize::MAX;
        for i in 0..active_count {
            let lane = lanes[active_slots[i]].as_ref().unwrap();
            min_full = min_full.min(lane.remaining_full());
        }

        let step_blocks = if min_full > 0 { min_full } else { 1 };
        let mut states = [MD5_INIT; MAX_LANES_CAP];
        let mut ptrs = [DUMMY_ZERO_BLOCK.as_ptr(); MAX_LANES_CAP];
        for i in 0..active_count {
            let lane = lanes[active_slots[i]].as_ref().unwrap();
            states[i] = lane.state;
            ptrs[i] = lane.current_ptr();
        }

        compress_lanes_with_backend(effective, &mut states, &ptrs, active_count, step_blocks);

        for i in 0..active_count {
            let slot = active_slots[i];
            let finished = {
                let lane = lanes[slot].as_mut().unwrap();
                lane.state = states[i];
                lane.block_idx += step_blocks;
                lane.block_idx >= lane.total_blocks()
            };
            if finished {
                let lane = lanes[slot].take().unwrap();
                results[lane.out_idx] = state_to_digest(&lane.state);
            }
        }
    }

    results
}

// ---------------------------------------------------------------------------
// Async cooperative dynamic-lane multi-buffer MD5 batcher for concurrent PUTs
// ---------------------------------------------------------------------------

struct LaneJob {
    state: [u32; 4],
    data: Bytes,
    full_blocks: usize,
    tail: [[u8; 64]; 2],
    tail_count: u8,
    block_idx: usize,
    used_simd: bool,
    /// `None` for the leader's own job; `Some(tx)` for enqueued followers.
    reply: Option<oneshot::Sender<[u8; 16]>>,
}

impl LaneJob {
    fn new(data: Bytes, reply: Option<oneshot::Sender<[u8; 16]>>) -> Self {
        let (full_blocks, tail, tail_count) = build_padding(&data);
        Self {
            state: MD5_INIT,
            data,
            full_blocks,
            tail,
            tail_count,
            block_idx: 0,
            used_simd: false,
            reply,
        }
    }

    #[inline]
    fn total_blocks(&self) -> usize {
        self.full_blocks + self.tail_count as usize
    }

    #[inline]
    fn remaining_full(&self) -> usize {
        self.full_blocks.saturating_sub(self.block_idx)
    }

    #[inline]
    fn current_ptr(&self) -> *const u8 {
        if self.block_idx < self.full_blocks {
            // SAFETY: block_idx < full_blocks => (block_idx + 1) * 64 <= data.len().
            unsafe { self.data.as_ptr().add(self.block_idx * 64) }
        } else {
            self.tail[self.block_idx - self.full_blocks].as_ptr()
        }
    }

    #[inline]
    fn is_cancelled_follower(&self) -> bool {
        self.reply.as_ref().is_some_and(|tx| tx.is_closed())
    }
}

#[derive(Default)]
struct BatcherInner {
    active_drivers: usize,
    pending: VecDeque<LaneJob>,
}

/// RAII guard tracking concurrent buffered `PutObject` requests in flight.
///
/// In the `EXP-490` prototype (`8826c8b`), `ops/object.rs` keeps this guard alive for the
/// full buffered `put_object` scope (including `store_object`) so single-core Tokio runtimes
/// still observe concurrent PUTs whose bodies arrive in a single socket read. Note that this
/// also lets disk-waiting PUTs inflate `inflight_puts` for small (`4 KiB`) payloads, which
/// contributes to the `4 KiB` overhead noted in `measurements/2026-12-25-simd-md5-experiment.md`;
/// a production PR should drop the guard before `store_object` alongside raising
/// `DEFAULT_MIN_BATCH_BYTES`.
pub struct PutInflightGuard<'a> {
    batcher: &'a SimdMd5Batcher,
}

impl Drop for PutInflightGuard<'_> {
    fn drop(&mut self) {
        self.batcher.inflight_puts.fetch_sub(1, Ordering::Relaxed);
    }
}

struct HasherCallGuard<'a> {
    batcher: &'a SimdMd5Batcher,
}

impl Drop for HasherCallGuard<'_> {
    fn drop(&mut self) {
        self.batcher.active_hashers.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Cancellation-safe RAII guard ensuring `active_drivers` is never leaked and any
/// unfinished follower lanes are returned to `pending` with a live drain driver.
struct DriverGuard {
    batcher: Arc<SimdMd5Batcher>,
    held_lanes: [Option<LaneJob>; MAX_LANES_CAP],
    active: bool,
}

impl DriverGuard {
    fn new(batcher: Arc<SimdMd5Batcher>) -> Self {
        Self {
            batcher,
            held_lanes: std::array::from_fn(|_| None),
            active: true,
        }
    }

    fn release_normally(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut need_spawn = false;
        {
            let mut inner = self.batcher.inner.lock();
            // Return any unfinished follower lanes (preserving mid-stream MD5 state) to front of queue.
            for slot in (0..MAX_LANES_CAP).rev() {
                if let Some(job) = self.held_lanes[slot].take() {
                    if job.reply.is_some() && !job.is_cancelled_follower() {
                        inner.pending.push_front(job);
                    }
                }
            }
            self.batcher
                .pending_count
                .store(inner.pending.len(), Ordering::Relaxed);

            if !inner.pending.is_empty() && inner.active_drivers == 1 {
                // Keep `active_drivers == 1` and hand off to a background drain task on Tokio
                // so the invariant `!pending.is_empty() ==> active_drivers > 0` never breaks.
                need_spawn = true;
            } else {
                inner.active_drivers = inner.active_drivers.saturating_sub(1);
            }
        }
        if need_spawn {
            let b = Arc::clone(&self.batcher);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let guard = DriverGuard::new(Arc::clone(&b));
                    b.run_driver_loop(guard, false).await;
                });
            } else {
                // Fallback for non-Tokio executors: drain synchronously on current thread.
                self.batcher.drain_sync_fallback();
            }
        }
    }
}

impl Drop for DriverGuard {
    fn drop(&mut self) {
        self.release_inner();
    }
}

/// Concurrent multi-buffer SIMD MD5 batcher shared across `S3ServiceState`.
pub struct SimdMd5Batcher {
    caps: CpuCaps,
    best_backend: SimdBackend,
    max_lanes: usize,
    min_batch_bytes: usize,
    slice_blocks: usize,
    max_drivers: usize,
    inflight_puts: AtomicUsize,
    active_hashers: AtomicUsize,
    pending_count: AtomicUsize,
    inner: Mutex<BatcherInner>,
    // Observability counters
    scalar_jobs: AtomicU64,
    simd_jobs: AtomicU64,
    simd_batches: AtomicU64,
    simd_batch_lanes_sum: AtomicU64,
    simd_blocks: AtomicU64,
    simd_batches_4: AtomicU64,
    simd_batches_8: AtomicU64,
    simd_batches_16: AtomicU64,
}

impl SimdMd5Batcher {
    /// Creates a batcher configured for the host CPU's detected SIMD capabilities.
    pub fn new() -> Arc<Self> {
        let caps = CpuCaps::detect();
        let best = caps.best_backend();
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .clamp(1, 64);
        Self::with_caps(
            caps,
            best,
            best.max_lanes(),
            DEFAULT_MIN_BATCH_BYTES,
            DEFAULT_SLICE_BLOCKS,
            cores,
        )
    }

    /// Creates a batcher with explicit tuning parameters (useful for tests & benchmarks).
    pub fn with_config(
        max_lanes: usize,
        min_batch_bytes: usize,
        slice_blocks: usize,
        max_drivers: usize,
    ) -> Arc<Self> {
        let caps = CpuCaps::detect();
        let best = caps.best_backend();
        Self::with_caps(
            caps,
            best,
            max_lanes.clamp(1, best.max_lanes().max(1)),
            min_batch_bytes,
            slice_blocks.max(1),
            max_drivers.max(1),
        )
    }

    fn with_caps(
        caps: CpuCaps,
        best_backend: SimdBackend,
        max_lanes: usize,
        min_batch_bytes: usize,
        slice_blocks: usize,
        max_drivers: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            caps,
            best_backend,
            max_lanes: max_lanes.clamp(1, MAX_LANES_CAP),
            min_batch_bytes,
            slice_blocks: slice_blocks.max(1),
            max_drivers: max_drivers.max(1),
            inflight_puts: AtomicUsize::new(0),
            active_hashers: AtomicUsize::new(0),
            pending_count: AtomicUsize::new(0),
            inner: Mutex::new(BatcherInner::default()),
            scalar_jobs: AtomicU64::new(0),
            simd_jobs: AtomicU64::new(0),
            simd_batches: AtomicU64::new(0),
            simd_batch_lanes_sum: AtomicU64::new(0),
            simd_blocks: AtomicU64::new(0),
            simd_batches_4: AtomicU64::new(0),
            simd_batches_8: AtomicU64::new(0),
            simd_batches_16: AtomicU64::new(0),
        })
    }

    /// Marks a concurrent buffered `PutObject` request in flight until the returned guard drops.
    #[inline]
    pub fn enter_inflight_put(&self) -> PutInflightGuard<'_> {
        self.inflight_puts.fetch_add(1, Ordering::Relaxed);
        PutInflightGuard { batcher: self }
    }

    #[inline]
    fn concurrency_hint(&self) -> usize {
        self.inflight_puts
            .load(Ordering::Relaxed)
            .max(self.active_hashers.load(Ordering::Relaxed))
    }

    /// Computes the 16-byte raw MD5 digest of `data`, batching concurrently arriving
    /// PUT bodies into multi-lane SIMD passes while keeping `c=1` overhead near zero.
    pub async fn hash_bytes(self: &Arc<Self>, data: &Bytes) -> [u8; 16] {
        if data.is_empty() {
            self.scalar_jobs.fetch_add(1, Ordering::Relaxed);
            return EMPTY_MD5;
        }
        if self.max_lanes <= 1 || data.len() < self.min_batch_bytes {
            self.scalar_jobs.fetch_add(1, Ordering::Relaxed);
            return md5_scalar_crate(data);
        }

        self.active_hashers.fetch_add(1, Ordering::Relaxed);
        let _call_guard = HasherCallGuard { batcher: self };

        // Zero-wait fast path when no other PUT is concurrently reading or hashing.
        if self.concurrency_hint() <= 1 && self.pending_count.load(Ordering::Relaxed) == 0 {
            self.scalar_jobs.fetch_add(1, Ordering::Relaxed);
            return md5_scalar_crate(data);
        }

        enum Role {
            Leader {
                guard: DriverGuard,
                yield_before_first_slice: bool,
            },
            Follower(oneshot::Receiver<[u8; 16]>),
        }

        let role = {
            let mut inner = self.inner.lock();
            if inner.active_drivers == 0 {
                inner.active_drivers = 1;
                let mut guard = DriverGuard::new(Arc::clone(self));
                guard.held_lanes[0] = Some(LaneJob::new(data.clone(), None));
                let yield_first = inner.pending.is_empty() && self.concurrency_hint() > 1;
                Role::Leader {
                    guard,
                    yield_before_first_slice: yield_first,
                }
            } else if inner.pending.len() + 1 >= self.max_lanes
                && inner.active_drivers < self.max_drivers
            {
                // Full SIMD batch already waiting: launch a parallel driver on this worker core.
                inner.active_drivers += 1;
                let mut guard = DriverGuard::new(Arc::clone(self));
                guard.held_lanes[0] = Some(LaneJob::new(data.clone(), None));
                for slot in 1..self.max_lanes {
                    if let Some(job) = inner.pending.pop_front() {
                        guard.held_lanes[slot] = Some(job);
                    } else {
                        break;
                    }
                }
                self.pending_count
                    .store(inner.pending.len(), Ordering::Relaxed);
                Role::Leader {
                    guard,
                    yield_before_first_slice: false,
                }
            } else {
                let (tx, rx) = oneshot::channel();
                inner.pending.push_back(LaneJob::new(data.clone(), Some(tx)));
                self.pending_count
                    .store(inner.pending.len(), Ordering::Relaxed);
                Role::Follower(rx)
            }
        };

        match role {
            Role::Follower(rx) => match rx.await {
                Ok(digest) => digest,
                Err(_) => {
                    // Defensive fallback: should never happen because DriverGuard re-queues on drop.
                    self.scalar_jobs.fetch_add(1, Ordering::Relaxed);
                    md5_scalar_crate(data)
                }
            },
            Role::Leader {
                guard,
                yield_before_first_slice,
            } => {
                if yield_before_first_slice {
                    // Yield once so ready concurrent PUT tasks on this Tokio worker can enqueue
                    // before our first SIMD slice (crucial on 1-core runtimes).
                    tokio::task::yield_now().await;
                }
                self.run_driver_loop(guard, true)
                    .await
                    .unwrap_or_else(|| md5_scalar_crate(data))
            }
        }
    }

    async fn run_driver_loop(
        self: &Arc<Self>,
        mut guard: DriverGuard,
        has_leader_job: bool,
    ) -> Option<[u8; 16]> {
        let mut leader_digest: Option<[u8; 16]> = None;
        let width = self.max_lanes;

        loop {
            // Drop any cancelled followers before filling slots.
            for slot in 0..width {
                if guard.held_lanes[slot]
                    .as_ref()
                    .is_some_and(LaneJob::is_cancelled_follower)
                {
                    guard.held_lanes[slot] = None;
                }
            }

            // Fill empty slots from `pending` whenever anything is queued.
            let mut active_slots = [0usize; MAX_LANES_CAP];
            let mut active_count = 0usize;
            for slot in 0..width {
                if guard.held_lanes[slot].is_some() {
                    active_slots[active_count] = slot;
                    active_count += 1;
                }
            }

            if active_count < width && self.pending_count.load(Ordering::Relaxed) > 0 {
                let mut inner = self.inner.lock();
                for slot in 0..width {
                    if guard.held_lanes[slot].is_none() {
                        while let Some(job) = inner.pending.pop_front() {
                            if !job.is_cancelled_follower() {
                                guard.held_lanes[slot] = Some(job);
                                break;
                            }
                        }
                    }
                }
                self.pending_count
                    .store(inner.pending.len(), Ordering::Relaxed);

                active_count = 0;
                for slot in 0..width {
                    if guard.held_lanes[slot].is_some() {
                        active_slots[active_count] = slot;
                        active_count += 1;
                    }
                }
            }

            if active_count == 0 {
                break;
            }

            if active_count == 1 {
                let slot = active_slots[0];
                let finished_job = {
                    let job = guard.held_lanes[slot].as_mut().unwrap();
                    if job.block_idx == 0 && job.total_blocks() <= self.slice_blocks {
                        let d = md5_scalar_crate(&job.data);
                        job.block_idx = job.total_blocks();
                        Some(d)
                    } else {
                        let full_rem = job.remaining_full();
                        let step = if full_rem > 0 {
                            full_rem.min(self.slice_blocks)
                        } else {
                            1
                        };
                        let ptr = job.current_ptr();
                        compress_blocks_scalar_1(&mut job.state, ptr, step);
                        job.block_idx += step;
                        if job.block_idx >= job.total_blocks() {
                            Some(state_to_digest(&job.state))
                        } else {
                            None
                        }
                    }
                };

                if let Some(digest) = finished_job {
                    let job = guard.held_lanes[slot].take().unwrap();
                    if job.used_simd {
                        self.simd_jobs.fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.scalar_jobs.fetch_add(1, Ordering::Relaxed);
                    }
                    match job.reply {
                        Some(tx) => {
                            let _ = tx.send(digest);
                        }
                        None => {
                            leader_digest = Some(digest);
                            break;
                        }
                    }
                } else if self.concurrency_hint() > 1
                    && self.pending_count.load(Ordering::Relaxed) == 0
                {
                    // One cooperative yield between 32 KiB slices while solo under concurrency
                    // lets single-core Tokio finish reading concurrent TCP bodies so they join!
                    tokio::task::yield_now().await;
                }
            } else {
                // Multi-lane SIMD pass over `active_count >= 2` lanes!
                let mut min_full = usize::MAX;
                for i in 0..active_count {
                    let job = guard.held_lanes[active_slots[i]].as_ref().unwrap();
                    min_full = min_full.min(job.remaining_full());
                }
                let max_step = if active_count == width {
                    self.slice_blocks.saturating_mul(4)
                } else {
                    self.slice_blocks
                };
                let step_blocks = if min_full > 0 {
                    min_full.min(max_step)
                } else {
                    1
                };

                let mut states = [MD5_INIT; MAX_LANES_CAP];
                let backend = self.caps.backend_for_lanes(active_count);
                {
                    let mut ptrs = [DUMMY_ZERO_BLOCK.as_ptr(); MAX_LANES_CAP];
                    for i in 0..active_count {
                        let job = guard.held_lanes[active_slots[i]].as_ref().unwrap();
                        states[i] = job.state;
                        ptrs[i] = job.current_ptr();
                    }
                    compress_lanes_with_backend(backend, &mut states, &ptrs, active_count, step_blocks);
                }

                let mut extra_tail_step = false;
                if min_full > 0 && step_blocks == min_full {
                    // If every active lane just finished its final full block and has exactly
                    // 1 padded tail block remaining (e.g. synchronized 4 KiB or 1 MiB bursts),
                    // compress that tail block immediately to retire all lanes in phase.
                    let all_at_single_tail = (0..active_count).all(|i| {
                        let job = guard.held_lanes[active_slots[i]].as_ref().unwrap();
                        job.block_idx + step_blocks == job.full_blocks && job.tail_count == 1
                    });
                    if all_at_single_tail {
                        let mut ptrs = [DUMMY_ZERO_BLOCK.as_ptr(); MAX_LANES_CAP];
                        for i in 0..active_count {
                            let job = guard.held_lanes[active_slots[i]].as_ref().unwrap();
                            ptrs[i] = job.tail[0].as_ptr();
                        }
                        compress_lanes_with_backend(backend, &mut states, &ptrs, active_count, 1);
                        extra_tail_step = true;
                    }
                }

                let total_step = step_blocks + usize::from(extra_tail_step);
                self.simd_batches.fetch_add(1, Ordering::Relaxed);
                self.simd_batch_lanes_sum
                    .fetch_add(active_count as u64, Ordering::Relaxed);
                self.simd_blocks
                    .fetch_add((active_count * total_step) as u64, Ordering::Relaxed);
                match backend.max_lanes() {
                    4 => {
                        self.simd_batches_4.fetch_add(1, Ordering::Relaxed);
                    }
                    8 => {
                        self.simd_batches_8.fetch_add(1, Ordering::Relaxed);
                    }
                    16 => {
                        self.simd_batches_16.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }

                let mut leader_done = false;
                for i in 0..active_count {
                    let slot = active_slots[i];
                    let done = {
                        let job = guard.held_lanes[slot].as_mut().unwrap();
                        job.state = states[i];
                        job.block_idx += total_step;
                        job.used_simd = true;
                        job.block_idx >= job.total_blocks()
                    };
                    if done {
                        let job = guard.held_lanes[slot].take().unwrap();
                        self.simd_jobs.fetch_add(1, Ordering::Relaxed);
                        match job.reply {
                            Some(tx) => {
                                let _ = tx.send(state_to_digest(&job.state));
                            }
                            None => {
                                leader_digest = Some(state_to_digest(&job.state));
                                leader_done = true;
                            }
                        }
                    }
                }

                if leader_done {
                    break;
                }

                // If we still have spare lanes and concurrent PUTs are in flight, yield once
                // between slices only if no followers are queued yet (keeps 1-core Tokio reactive).
                let remaining_active = (0..width)
                    .filter(|&s| guard.held_lanes[s].is_some())
                    .count();
                if remaining_active < width
                    && self.concurrency_hint() > remaining_active
                    && self.pending_count.load(Ordering::Relaxed) == 0
                {
                    tokio::task::yield_now().await;
                }
            }

            // If this is a background drain loop (no leader job), keep draining until empty.
            if !has_leader_job {
                let any_held = (0..width).any(|s| guard.held_lanes[s].is_some());
                if !any_held && self.pending_count.load(Ordering::Relaxed) == 0 {
                    break;
                }
            }
        }

        guard.release_normally();
        leader_digest
    }

    /// Synchronous drain fallback used only if dropped outside a Tokio runtime.
    fn drain_sync_fallback(&self) {
        loop {
            let batch: Vec<LaneJob> = {
                let mut inner = self.inner.lock();
                if inner.pending.is_empty() {
                    inner.active_drivers = inner.active_drivers.saturating_sub(1);
                    self.pending_count.store(0, Ordering::Relaxed);
                    return;
                }
                let mut v = Vec::with_capacity(self.max_lanes);
                for _ in 0..self.max_lanes {
                    if let Some(j) = inner.pending.pop_front() {
                        v.push(j);
                    } else {
                        break;
                    }
                }
                self.pending_count
                    .store(inner.pending.len(), Ordering::Relaxed);
                v
            };

            for mut job in batch {
                if job.is_cancelled_follower() {
                    continue;
                }
                while job.block_idx < job.total_blocks() {
                    let full_rem = job.remaining_full();
                    let step = if full_rem > 0 { full_rem } else { 1 };
                    let ptr = job.current_ptr();
                    compress_blocks_scalar_1(&mut job.state, ptr, step);
                    job.block_idx += step;
                }
                self.scalar_jobs.fetch_add(1, Ordering::Relaxed);
                if let Some(tx) = job.reply {
                    let _ = tx.send(state_to_digest(&job.state));
                }
            }
        }
    }

    /// Returns a snapshot of the SIMD MD5 batcher counters.
    pub fn stats(&self) -> SimdMd5Stats {
        SimdMd5Stats {
            backend: self.best_backend.as_str(),
            max_lanes: self.max_lanes,
            scalar_jobs: self.scalar_jobs.load(Ordering::Relaxed),
            simd_jobs: self.simd_jobs.load(Ordering::Relaxed),
            simd_batches: self.simd_batches.load(Ordering::Relaxed),
            simd_batch_lanes_sum: self.simd_batch_lanes_sum.load(Ordering::Relaxed),
            simd_blocks: self.simd_blocks.load(Ordering::Relaxed),
            simd_batches_4: self.simd_batches_4.load(Ordering::Relaxed),
            simd_batches_8: self.simd_batches_8.load(Ordering::Relaxed),
            simd_batches_16: self.simd_batches_16.load(Ordering::Relaxed),
        }
    }

    /// Renders Prometheus metrics for `/_awanfs/metrics`.
    pub fn render_metrics(&self, out: &mut String) {
        let s = self.stats();
        let _ = writeln!(
            out,
            "# HELP awanfs_md5_simd_backend_info Active multi-buffer SIMD MD5 backend and max width (EXP-490).\n# TYPE awanfs_md5_simd_backend_info gauge\nawanfs_md5_simd_backend_info{{backend=\"{}\",max_lanes=\"{}\"}} 1",
            s.backend, s.max_lanes
        );
        let _ = writeln!(
            out,
            "# HELP awanfs_md5_simd_max_lanes Maximum SIMD lane width active on this host (EXP-490).\n# TYPE awanfs_md5_simd_max_lanes gauge\nawanfs_md5_simd_max_lanes {}",
            s.max_lanes
        );
        let rows: &[(&str, &str, u64)] = &[
            ("awanfs_md5_scalar_jobs_total", "PUT ETag MD5 jobs completed on the scalar fast path.", s.scalar_jobs),
            ("awanfs_md5_simd_jobs_total", "PUT ETag MD5 jobs hashed through multi-lane SIMD.", s.simd_jobs),
            ("awanfs_md5_simd_batches_total", "Multi-lane SIMD MD5 batch invocations.", s.simd_batches),
            ("awanfs_md5_simd_batch_lanes_total", "Sum of active lane counts across multi-lane SIMD MD5 batches.", s.simd_batch_lanes_sum),
            ("awanfs_md5_simd_blocks_total", "Total 64-byte MD5 blocks compressed via multi-lane SIMD.", s.simd_blocks),
            ("awanfs_md5_simd_batches_4_total", "4-lane SIMD MD5 batch invocations (SSE2/AVX512VL4/NEON).", s.simd_batches_4),
            ("awanfs_md5_simd_batches_8_total", "8-lane SIMD MD5 batch invocations (AVX2/AVX512VL8).", s.simd_batches_8),
            ("awanfs_md5_simd_batches_16_total", "16-lane SIMD MD5 batch invocations (AVX-512F).", s.simd_batches_16),
        ];
        for (name, help, val) in rows {
            let _ = writeln!(out, "# HELP {} {}\n# TYPE {} counter\n{} {}", name, help, name, name, val);
        }
    }
}
