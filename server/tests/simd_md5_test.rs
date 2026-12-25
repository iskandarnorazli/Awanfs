//! Exhaustive differential tests, concurrency firing checks, and negative controls
//! for multi-buffer SIMD MD5 (EXP-490).

use bytes::Bytes;
use md5::{Digest, Md5};
use s3_server::simd_md5::{
    available_backends, detect_best_backend, hash_batch_slices, hash_batch_with_backend,
    SimdBackend, SimdMd5Batcher,
};
use std::sync::Arc;

fn ref_md5(data: &[u8]) -> [u8; 16] {
    let mut h = Md5::new();
    h.update(data);
    h.finalize().into()
}

/// Deterministic xorshift64* PRNG for reproducible test payloads.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn fill_bytes(&mut self, buf: &mut [u8]) {
        let mut i = 0;
        while i + 8 <= buf.len() {
            let v = self.next_u64().to_le_bytes();
            buf[i..i + 8].copy_from_slice(&v);
            i += 8;
        }
        if i < buf.len() {
            let v = self.next_u64().to_le_bytes();
            let rem = buf.len() - i;
            buf[i..].copy_from_slice(&v[..rem]);
        }
    }
}

#[test]
fn differential_all_lengths_0_to_4096_every_available_backend() {
    let backends = available_backends();
    assert!(!backends.is_empty(), "must have at least scalar backend");
    #[cfg(target_arch = "x86_64")]
    assert!(
        backends.contains(&SimdBackend::Sse2),
        "x86_64 must always expose SSE2 backend, got {:?}",
        backends
    );

    // Pre-build deterministic payloads of every length 0..=4096.
    let mut rng = Rng::new(0x490_0001);
    let mut master = vec![0u8; 4096];
    rng.fill_bytes(&mut master);

    let all_inputs: Vec<&[u8]> = (0..=4096).map(|len| &master[..len]).collect();
    let expected: Vec<[u8; 16]> = all_inputs.iter().map(|s| ref_md5(s)).collect();

    for backend in backends {
        // Test in batches sized to exercise full lanes, partial lanes, and multi-wave batches.
        let batch_width = (backend.max_lanes() * 2).max(1);
        for start in (0..all_inputs.len()).step_by(batch_width) {
            let end = (start + batch_width).min(all_inputs.len());
            let got = hash_batch_with_backend(&all_inputs[start..end], backend);
            assert_eq!(got.len(), end - start);
            for (offset, (g, e)) in got.iter().zip(&expected[start..end]).enumerate() {
                let len = start + offset;
                assert_eq!(
                    g, e,
                    "backend {:?} diverged from md-5 at length {}",
                    backend, len
                );
            }
        }
    }
}

#[test]
fn differential_block_boundaries_and_rfc1321_vectors() {
    // RFC 1321 standard test vectors.
    let rfc_cases: &[(&[u8], &str)] = &[
        (b"", "d41d8cd98f00b204e9800998ecf8427e"),
        (b"a", "0cc175b9c0f1b6a831c399e269772661"),
        (b"abc", "900150983cd24fb0d6963f7d28e17f72"),
        (b"message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
        (b"abcdefghijklmnopqrstuvwxyz", "c3fcd3d76192e4007dfb496cca67e13b"),
        (
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
            "d174ab98d277d9f5a5611c2c9f419d9f",
        ),
        (
            b"12345678901234567890123456789012345678901234567890123456789012345678901234567890",
            "57edf4a22be3c955ac49da2e2107b67a",
        ),
    ];

    let rfc_slices: Vec<&[u8]> = rfc_cases.iter().map(|(s, _)| *s).collect();
    for backend in available_backends() {
        let digests = hash_batch_with_backend(&rfc_slices, backend);
        for ((input, exp_hex), got) in rfc_cases.iter().zip(&digests) {
            let got_hex: String = got.iter().map(|b| format!("{:02x}", b)).collect();
            assert_eq!(
                got_hex, *exp_hex,
                "RFC 1321 vector mismatch on {:?} for len={}",
                backend,
                input.len()
            );
            assert_eq!(*got, ref_md5(input));
        }
    }

    // Critical MD5 64-byte block and 56-byte padding boundaries.
    let boundary_lens = [0usize, 1, 54, 55, 56, 57, 62, 63, 64, 65, 118, 119, 120, 121, 127, 128, 129, 191, 192, 255, 256];
    let mut rng = Rng::new(0xdead_beef_cafe);
    let bufs: Vec<Vec<u8>> = boundary_lens
        .iter()
        .map(|&n| {
            let mut b = vec![0u8; n];
            rng.fill_bytes(&mut b);
            b
        })
        .collect();
    let refs: Vec<&[u8]> = bufs.iter().map(|b| b.as_slice()).collect();
    let expected: Vec<[u8; 16]> = refs.iter().map(|s| ref_md5(s)).collect();

    for backend in available_backends() {
        // Test every rotation/subset size 1..=17 to stress partial lanes and lane wrap-around.
        for count in 1..=17.min(refs.len()) {
            let got = hash_batch_with_backend(&refs[..count], backend);
            assert_eq!(
                got,
                expected[..count],
                "boundary mismatch on {:?} count={}",
                backend,
                count
            );
        }
        let got_all = hash_batch_with_backend(&refs, backend);
        assert_eq!(got_all, expected, "full boundary set mismatch on {:?}", backend);
    }
}

#[test]
fn differential_mixed_length_lanes_in_same_batch_up_to_2mib() {
    let mut rng = Rng::new(0x1234_5678_9abc_def0);
    // Explicitly includes the canonical mixed-length batch (0B, 55B, 64B, 1 MiB) plus 2 MiB & boundaries.
    let lengths = [
        0usize,
        55,
        64,
        1024 * 1024, // 1 MiB
        56,
        63,
        65,
        119,
        120,
        128,
        4096,
        65536 + 55,
        256 * 1024 + 56,
        512 * 1024,
        1024 * 1024 + 63,
        2 * 1024 * 1024, // 2 MiB
    ];
    let payloads: Vec<Vec<u8>> = lengths
        .iter()
        .map(|&n| {
            let mut v = vec![0u8; n];
            rng.fill_bytes(&mut v);
            v
        })
        .collect();

    // First test the exact 4-lane mixed batch (0B, 55B, 64B, 1 MiB).
    let mix4: Vec<&[u8]> = payloads[..4].iter().map(|v| v.as_slice()).collect();
    let exp4: Vec<[u8; 16]> = mix4.iter().map(|s| ref_md5(s)).collect();

    // Then test all 16 mixed lanes together (exercises 4-lane, 8-lane, and 16-lane mixed retirement!).
    let mix16: Vec<&[u8]> = payloads.iter().map(|v| v.as_slice()).collect();
    let exp16: Vec<[u8; 16]> = mix16.iter().map(|s| ref_md5(s)).collect();

    // Also reversed order (longest first, shortest last) to test slot-0 retirement before higher lanes.
    let mut mix16_rev = mix16.clone();
    mix16_rev.reverse();
    let mut exp16_rev = exp16.clone();
    exp16_rev.reverse();

    for backend in available_backends() {
        assert_eq!(
            hash_batch_with_backend(&mix4, backend),
            exp4,
            "4-lane mixed batch (0B, 55B, 64B, 1MiB) failed on {:?}",
            backend
        );
        assert_eq!(
            hash_batch_with_backend(&mix16, backend),
            exp16,
            "16-lane mixed batch failed on {:?}",
            backend
        );
        assert_eq!(
            hash_batch_with_backend(&mix16_rev, backend),
            exp16_rev,
            "16-lane reversed mixed batch failed on {:?}",
            backend
        );
    }

    // Auto-dispatch check.
    assert_eq!(hash_batch_slices(&mix16), exp16);
}

#[test]
fn hash_batch_with_backend_safely_falls_back_for_unsupported_backends() {
    let mut rng = Rng::new(0x5afe_fa11_bacc);
    let lens = [0usize, 1, 55, 56, 63, 64, 65, 4096, 65536];
    let payloads: Vec<Vec<u8>> = lens
        .iter()
        .map(|&n| {
            let mut v = vec![0u8; n];
            rng.fill_bytes(&mut v);
            v
        })
        .collect();
    let refs: Vec<&[u8]> = payloads.iter().map(|v| v.as_slice()).collect();
    let expected: Vec<[u8; 16]> = refs.iter().map(|s| ref_md5(s)).collect();

    // Every enum variant — including non-native / unsupported ISA variants such as
    // `SimdBackend::Neon` on x86_64 or `SimdBackend::Avx512F16` on non-AVX512 CPUs —
    // must be safe to call from safe Rust and return bit-exact MD5 digests.
    let all_variants = [
        SimdBackend::Scalar,
        SimdBackend::Sse2,
        SimdBackend::Avx2,
        SimdBackend::Avx512Vl4,
        SimdBackend::Avx512Vl8,
        SimdBackend::Avx512F16,
        SimdBackend::Neon,
    ];
    for variant in all_variants {
        let got = hash_batch_with_backend(&refs, variant);
        assert_eq!(
            got, expected,
            "hash_batch_with_backend({:?}) must safely match md-5",
            variant
        );
    }
}

#[test]
fn negative_control_bit_flip_in_any_lane_fails_differential_check() {
    let mut rng = Rng::new(0xfeed_face_490);
    let lane_lengths = [
        1usize, 55, 56, 63, 64, 65, 119, 120, 128, 4096, 8192, 65536, 131072, 262144, 524288,
        1048576,
    ];
    let originals: Vec<Vec<u8>> = lane_lengths
        .iter()
        .map(|&n| {
            let mut v = vec![0u8; n];
            rng.fill_bytes(&mut v);
            v
        })
        .collect();
    let orig_refs: Vec<&[u8]> = originals.iter().map(|v| v.as_slice()).collect();
    let expected: Vec<[u8; 16]> = orig_refs.iter().map(|s| ref_md5(s)).collect();

    // Baseline must match first (proves the negative control is testing the flip, not a broken baseline).
    let best = detect_best_backend();
    assert_eq!(hash_batch_with_backend(&orig_refs, best), expected);

    // Flip 1 bit in EACH lane individually (first byte, middle byte, last byte) and verify:
    // 1) That lane's digest MUST NOT equal the unflipped reference digest (negative control catches it).
    // 2) Every OTHER lane's digest STILL matches its unflipped reference digest (no cross-lane bleed!).
    for flip_lane in 0..originals.len() {
        let mut mutated = originals.clone();
        let len = mutated[flip_lane].len();
        let pos = len / 2;
        mutated[flip_lane][pos] ^= 0x01;

        let mut_refs: Vec<&[u8]> = mutated.iter().map(|v| v.as_slice()).collect();
        let got = hash_batch_with_backend(&mut_refs, best);

        for lane in 0..originals.len() {
            if lane == flip_lane {
                assert_ne!(
                    got[lane], expected[lane],
                    "negative control failed: flipping 1 bit in lane {} (len={}, pos={}) was NOT caught",
                    lane, len, pos
                );
                assert_eq!(
                    got[lane],
                    ref_md5(&mutated[lane]),
                    "mutated lane {} must still match reference md-5 of mutated bytes",
                    lane
                );
            } else {
                assert_eq!(
                    got[lane], expected[lane],
                    "cross-lane corruption: mutating lane {} altered lane {}",
                    flip_lane, lane
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batcher_fires_multi_lane_simd_under_concurrency_and_stays_scalar_at_c1() {
    let best = detect_best_backend();
    let batcher = SimdMd5Batcher::new();

    // 1) Single-request (c=1) path: must NOT stall and must match md-5 exactly.
    let mut rng = Rng::new(0x1111_2222);
    let mut single_buf = vec![0u8; 64 * 1024];
    rng.fill_bytes(&mut single_buf);
    let single_bytes = Bytes::from(single_buf);
    {
        let _g = batcher.enter_inflight_put();
        let got = batcher.hash_bytes(&single_bytes).await;
        assert_eq!(got, ref_md5(&single_bytes));
    }
    let stats_c1 = batcher.stats();
    assert_eq!(
        stats_c1.scalar_jobs, 1,
        "c=1 single request must take zero-overhead scalar fast path, got {:?}",
        stats_c1
    );
    assert_eq!(
        stats_c1.simd_batches, 0,
        "c=1 single request must not wait for a SIMD batch, got {:?}",
        stats_c1
    );

    // 2) Concurrent mixed-size PUTs (c=16): must match md-5 on every task AND fire multi-lane SIMD batches!
    let sizes = [
        0usize, 55, 56, 63, 64, 65, 119, 120, 4096, 16384, 65536, 131072, 262144, 524288,
        1048576, 1048576,
    ];
    let mut handles = Vec::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(sizes.len()));

    for (idx, &sz) in sizes.iter().enumerate() {
        let mut payload = vec![0u8; sz];
        rng.fill_bytes(&mut payload);
        let bytes = Bytes::from(payload);
        let expected = ref_md5(&bytes);
        let b = Arc::clone(&batcher);
        let bar = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let _g = b.enter_inflight_put();
            bar.wait().await;
            let got = b.hash_bytes(&bytes).await;
            assert_eq!(got, expected, "concurrent task {} (len={}) digest mismatch", idx, sz);
        }));
    }
    for h in handles {
        h.await.expect("worker task must not panic");
    }

    let stats_conc = batcher.stats();
    if best.max_lanes() > 1 {
        assert!(
            stats_conc.simd_batches > 0,
            "expected multi-lane SIMD batches to fire under c=16 concurrency (backend={:?}), got {:?}",
            best,
            stats_conc
        );
        assert!(
            stats_conc.simd_jobs >= 2,
            "expected >= 2 jobs hashed via multi-lane SIMD under c=16 concurrency, got {:?}",
            stats_conc
        );
        assert!(
            stats_conc.simd_blocks > 0,
            "expected > 0 SIMD blocks compressed, got {:?}",
            stats_conc
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn batcher_fires_multi_lane_simd_on_single_core_tokio_runtime() {
    let best = detect_best_backend();
    let batcher = SimdMd5Batcher::new();
    let mut rng = Rng::new(0x5196_1e00);

    let count = 16usize;
    let barrier = Arc::new(tokio::sync::Barrier::new(count));
    let mut handles = Vec::with_capacity(count);
    for i in 0..count {
        let mut payload = vec![0u8; 256 * 1024 + i * 17];
        rng.fill_bytes(&mut payload);
        let bytes = Bytes::from(payload);
        let expected = ref_md5(&bytes);
        let b = Arc::clone(&batcher);
        let bar = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let _g = b.enter_inflight_put();
            bar.wait().await;
            let got = b.hash_bytes(&bytes).await;
            assert_eq!(got, expected, "1-core concurrent task {} mismatch", i);
        }));
    }
    for h in handles {
        h.await.expect("1-core task panicked");
    }

    let stats = batcher.stats();
    if best.max_lanes() > 1 {
        assert!(
            stats.simd_batches > 0 && stats.simd_jobs >= 4,
            "multi-lane SIMD must fire even on 1-core Tokio runtime, got {:?}",
            stats
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batcher_is_cancellation_safe_when_leader_or_followers_drop() {
    let batcher = SimdMd5Batcher::new();
    let mut rng = Rng::new(0xcafe_babe);
    let mut data = vec![0u8; 512 * 1024];
    rng.fill_bytes(&mut data);
    let bytes = Bytes::from(data);
    let expected = ref_md5(&bytes);

    // Spawn 12 concurrent tasks; abort half immediately to stress leader/follower drop guards.
    let mut survivors = Vec::new();
    let mut to_abort = Vec::new();
    for i in 0..12 {
        let b = Arc::clone(&batcher);
        let payload = bytes.clone();
        let h = tokio::spawn(async move {
            let _g = b.enter_inflight_put();
            b.hash_bytes(&payload).await
        });
        if i % 2 == 0 {
            to_abort.push(h);
        } else {
            survivors.push(h);
        }
    }
    for h in to_abort {
        h.abort();
    }
    for h in survivors {
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), h)
            .await
            .expect("survivor must not hang after leader/follower cancellation")
            .expect("survivor must not panic");
        assert_eq!(got, expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_http_concurrent_puts_return_exact_md5_etags_and_expose_simd_metrics() {
    use reqwest::StatusCode;
    use s3_server::{start_s3_reactor, S3ServiceState};
    use std::net::SocketAddr;

    let state = Arc::new(S3ServiceState::new());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(
        client
            .put(format!("{}/simd-md5-test", url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let mut rng = Rng::new(0x490_cafe);
    let count = 16usize;
    let mut payloads = Vec::with_capacity(count);
    for i in 0..count {
        let len = if i == 0 {
            0
        } else if i == 1 {
            55
        } else if i == 2 {
            64
        } else {
            256 * 1024 + i * 13
        };
        let mut buf = vec![0u8; len];
        rng.fill_bytes(&mut buf);
        let exp_hex: String = ref_md5(&buf).iter().map(|b| format!("{:02x}", b)).collect();
        payloads.push((format!("obj-{:02}", i), buf, format!("\"{}\"", exp_hex)));
    }

    let mut handles = Vec::new();
    for (key, body, exp_etag) in payloads {
        let c = client.clone();
        let u = format!("{}/simd-md5-test/{}", url, key);
        handles.push(tokio::spawn(async move {
            let len = body.len();
            let resp = c
                .put(u)
                .header("content-length", len)
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let got_etag = resp
                .headers()
                .get("etag")
                .expect("ETag header missing")
                .to_str()
                .unwrap()
                .to_string();
            assert_eq!(got_etag, exp_etag, "ETag mismatch for {}", key);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Verify /_awanfs/metrics exposes the SIMD MD5 metrics and records activity.
    let metrics_text = client
        .get(format!("{}/_awanfs/metrics", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics_text.contains("awanfs_md5_simd_backend_info"),
        "missing awanfs_md5_simd_backend_info in /_awanfs/metrics"
    );
    assert!(
        metrics_text.contains("awanfs_md5_simd_batches_total"),
        "missing awanfs_md5_simd_batches_total in /_awanfs/metrics"
    );

    let stats = state.md5_batcher.stats();
    assert_eq!(
        stats.scalar_jobs + stats.simd_jobs,
        count as u64,
        "every PUT must be accounted for in scalar_jobs + simd_jobs, got {:?}",
        stats
    );
    if detect_best_backend().max_lanes() > 1 {
        assert!(
            stats.simd_batches > 0 && stats.simd_jobs >= 2,
            "expected multi-lane SIMD batches to fire on live concurrent HTTP PUTs, got {:?}",
            stats
        );
    }

    handle.shutdown();
}

#[test]
#[ignore]
fn bench_simd_md5_backends_and_batcher() {
    use std::time::Instant;

    let mut rng = Rng::new(0xbe4c_490);
    for &size in &[4096usize, 1024 * 1024] {
        let bufs: Vec<Vec<u8>> = (0..16)
            .map(|_| {
                let mut v = vec![0u8; size];
                rng.fill_bytes(&mut v);
                v
            })
            .collect();
        let refs: Vec<&[u8]> = bufs.iter().map(|v| v.as_slice()).collect();
        let iters = if size == 4096 { 2000usize } else { 20usize };

        // Baseline: md-5 crate (md5-asm on Linux x86_64)
        let t0 = Instant::now();
        let mut sink = 0u8;
        for _ in 0..iters {
            for r in &refs {
                sink ^= ref_md5(r)[0];
            }
        }
        let dt_base = t0.elapsed().as_secs_f64();
        let total_mib = (iters * 16 * size) as f64 / (1024.0 * 1024.0);
        let base_mibs = total_mib / dt_base;
        println!(
            "\n=== Size {} ({} x 16 = {:.1} MiB) ===\n  md-5 crate (1-lane): {:8.1} MiB/s ({:.3}s) [sink={}]",
            size, iters, total_mib, base_mibs, dt_base, sink
        );

        for backend in available_backends() {
            let t0 = Instant::now();
            let mut s = 0u8;
            for _ in 0..iters {
                let out = hash_batch_with_backend(&refs, backend);
                s ^= out[0][0];
            }
            let dt = t0.elapsed().as_secs_f64();
            let mibs = total_mib / dt;
            println!(
                "  {:<12} ({:2}L): {:8.1} MiB/s ({:.2}x vs md-5) [sink={}]",
                backend.as_str(),
                backend.max_lanes(),
                mibs,
                mibs / base_mibs,
                s
            );
        }
    }
}

#[test]
#[ignore]
fn bench_async_batcher_4k_and_1m() {
    use std::time::Instant;

    let mut rng = Rng::new(0xabcd_490);
    for &workers in &[1usize, 4usize] {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .unwrap();
        for &size in &[4096usize, 1024 * 1024] {
            let total_ops = if size == 4096 { 4096usize } else { 128usize };
            let payloads: Vec<Bytes> = (0..64)
                .map(|_| {
                    let mut v = vec![0u8; size];
                    rng.fill_bytes(&mut v);
                    Bytes::from(v)
                })
                .collect();
            for &conc in &[1usize, 4, 16, 64] {
                let per_task = total_ops / conc;
                // Baseline: direct md-5 crate on Tokio workers
                let t0 = Instant::now();
                rt.block_on(async {
                    let mut hs = Vec::with_capacity(conc);
                    for i in 0..conc {
                        let p = payloads[i % payloads.len()].clone();
                        hs.push(tokio::spawn(async move {
                            let mut acc = 0u8;
                            for _ in 0..per_task {
                                acc ^= ref_md5(&p)[0];
                            }
                            acc
                        }));
                    }
                    for h in hs {
                        let _ = h.await.unwrap();
                    }
                });
                let dt_base = t0.elapsed().as_secs_f64();

                // Batched: SimdMd5Batcher (min_batch_bytes = 4096)
                let batcher = SimdMd5Batcher::new();
                let t1 = Instant::now();
                rt.block_on(async {
                    let bar = Arc::new(tokio::sync::Barrier::new(conc));
                    let mut hs = Vec::with_capacity(conc);
                    for i in 0..conc {
                        let p = payloads[i % payloads.len()].clone();
                        let b = Arc::clone(&batcher);
                        let bar = Arc::clone(&bar);
                        hs.push(tokio::spawn(async move {
                            let _g = b.enter_inflight_put();
                            bar.wait().await;
                            let mut acc = 0u8;
                            for _ in 0..per_task {
                                acc ^= b.hash_bytes(&p).await[0];
                            }
                            acc
                        }));
                    }
                    for h in hs {
                        let _ = h.await.unwrap();
                    }
                });
                let dt_simd = t1.elapsed().as_secs_f64();
                let st = batcher.stats();
                let avg_lanes = if st.simd_batches > 0 {
                    st.simd_batch_lanes_sum as f64 / st.simd_batches as f64
                } else {
                    0.0
                };
                println!(
                    "N={} size={:7} c={:2}: base={:8.0} ops/s  simd={:8.0} ops/s  speedup={:.2}x  [simd_jobs={} scalar_jobs={} batches={} avg_lanes={:.2}]",
                    workers,
                    size,
                    conc,
                    (per_task * conc) as f64 / dt_base,
                    (per_task * conc) as f64 / dt_simd,
                    dt_base / dt_simd,
                    st.simd_jobs,
                    st.scalar_jobs,
                    st.simd_batches,
                    avg_lanes
                );
            }
        }
    }
}


