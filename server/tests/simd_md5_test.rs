//! Exhaustive differential tests, concurrency firing checks, Option A policy gates,
//! and negative controls for multi-buffer SIMD MD5 (#490).

use bytes::Bytes;
use md5::{Digest, Md5};
use s3_server::simd_md5::{
    available_backends, detect_best_backend, hash_batch_slices, hash_batch_with_backend,
    SimdBackend, SimdMd5Batcher, DEFAULT_MAX_LANES, DEFAULT_MIN_BATCH_BYTES, DEFAULT_SLICE_BLOCKS,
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
fn default_config_enforces_64kib_threshold_and_8_lane_cap() {
    assert_eq!(
        DEFAULT_MIN_BATCH_BYTES, 65_536,
        "Owner decision Option A requires DEFAULT_MIN_BATCH_BYTES = 65536 (64 KiB)"
    );
    assert_eq!(
        DEFAULT_MAX_LANES, 8,
        "Owner decision Option A caps default wave batching at 8 lanes"
    );
    let batcher = SimdMd5Batcher::new();
    let stats = batcher.stats();
    assert!(
        stats.max_lanes <= 8,
        "default batcher must cap max_lanes at <= 8 to avoid 16-lane wave P99 tail on Windows, got {:?}",
        stats
    );
    if detect_best_backend().max_lanes() >= 8 {
        assert_eq!(
            stats.max_lanes, 8,
            "8-lane+ capable CPUs should default to 8 lanes, got {:?}",
            stats
        );
        assert!(
            stats.backend == "avx512vl8" || stats.backend == "avx2",
            "8-lane default backend should report avx512vl8 or avx2, got {:?}",
            stats
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_kib_concurrent_puts_stay_strictly_scalar_with_zero_simd_jobs() {
    let batcher = SimdMd5Batcher::new();
    let mut rng = Rng::new(0x4096_0490);
    let count = 64usize;
    let barrier = Arc::new(tokio::sync::Barrier::new(count));
    let mut handles = Vec::with_capacity(count);

    for i in 0..count {
        // Test 4 KiB and 63 KiB (just below 64 KiB threshold).
        let sz = if i % 4 == 0 { 65_535 } else { 4096 };
        let mut buf = vec![0u8; sz];
        rng.fill_bytes(&mut buf);
        let bytes = Bytes::from(buf);
        let expected = ref_md5(&bytes);
        let b = Arc::clone(&batcher);
        let bar = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let _g = b.enter_inflight_put();
            bar.wait().await;
            let got = b.hash_bytes(&bytes).await;
            assert_eq!(got, expected, "small-payload task {} (len={}) mismatch", i, sz);
        }));
    }
    for h in handles {
        h.await.expect("4 KiB task must not panic");
    }

    let st = batcher.stats();
    assert_eq!(
        st.simd_jobs, 0,
        "all < 64 KiB PUTs must stay strictly scalar (0 SIMD jobs), got {:?}",
        st
    );
    assert_eq!(
        st.simd_batches, 0,
        "all < 64 KiB PUTs must record 0 SIMD batches, got {:?}",
        st
    );
    assert_eq!(
        st.scalar_jobs, count as u64,
        "every < 64 KiB PUT must be counted on scalar fast path, got {:?}",
        st
    );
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
    let boundary_lens = [
        0usize, 1, 54, 55, 56, 57, 62, 63, 64, 65, 118, 119, 120, 121, 127, 128, 129, 191, 192,
        255, 256,
    ];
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

    let mix4: Vec<&[u8]> = payloads[..4].iter().map(|v| v.as_slice()).collect();
    let exp4: Vec<[u8; 16]> = mix4.iter().map(|s| ref_md5(s)).collect();

    let mix16: Vec<&[u8]> = payloads.iter().map(|v| v.as_slice()).collect();
    let exp16: Vec<[u8; 16]> = mix16.iter().map(|s| ref_md5(s)).collect();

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
    let mut rng = Rng::new(0xfeed_face_0490);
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

    let best = detect_best_backend();
    assert_eq!(hash_batch_with_backend(&orig_refs, best), expected);

    // Flip 1 bit in EACH lane individually at first, middle, and last byte positions.
    for flip_lane in 0..originals.len() {
        let len = originals[flip_lane].len();
        for pos in [0usize, len / 2, len - 1] {
            let mut mutated = originals.clone();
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

    // 2) Concurrent mixed-size PUTs (c=16): < 64 KiB stays scalar; >= 64 KiB fires <= 8L SIMD!
    let sizes = [
        0usize, 55, 56, 63, 64, 65, 4096, 16384, 65536, 131072, 262144, 524288, 1048576, 1048576,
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
    assert_eq!(
        stats_conc.simd_batches_16, 0,
        "default 8-lane cap must never invoke 16-lane batches, got {:?}",
        stats_conc
    );
    if best.max_lanes() > 1 {
        assert!(
            stats_conc.simd_batches > 0,
            "expected multi-lane SIMD batches to fire under >=64KiB concurrency (backend={:?}), got {:?}",
            best,
            stats_conc
        );
        assert!(
            stats_conc.simd_jobs >= 2,
            "expected >= 2 jobs hashed via multi-lane SIMD under concurrency, got {:?}",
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
    assert_eq!(
        stats.simd_batches_16, 0,
        "default 8-lane cap must never emit 16-lane batches on 1-core runtime, got {:?}",
        stats
    );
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

    // Phase 1: 16 concurrent 4 KiB PUTs must stay 100% scalar (0 SIMD jobs, 0 SIMD batches).
    let mut rng = Rng::new(0x490_4096);
    let mut small_handles = Vec::new();
    for i in 0..16usize {
        let mut buf = vec![0u8; 4096];
        rng.fill_bytes(&mut buf);
        let exp_etag = format!(
            "\"{}\"",
            ref_md5(&buf).iter().map(|b| format!("{:02x}", b)).collect::<String>()
        );
        let c = client.clone();
        let u = format!("{}/simd-md5-test/small-{:02}", url, i);
        small_handles.push(tokio::spawn(async move {
            let resp = c
                .put(u)
                .header("content-length", 4096)
                .body(buf)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                resp.headers().get("etag").unwrap().to_str().unwrap(),
                exp_etag
            );
        }));
    }
    for h in small_handles {
        h.await.unwrap();
    }
    let stats_small = state.md5_batcher.stats();
    assert_eq!(
        stats_small.simd_jobs, 0,
        "live HTTP 4 KiB concurrent PUTs must never enter SIMD batching, got {:?}",
        stats_small
    );
    assert_eq!(
        stats_small.simd_batches, 0,
        "live HTTP 4 KiB concurrent PUTs must record 0 SIMD batches, got {:?}",
        stats_small
    );
    assert_eq!(stats_small.scalar_jobs, 16);

    // Phase 2: 16 concurrent mixed PUTs (0B, 55B, 64B, and >= 256 KiB) fire SIMD and match md-5.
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
        let content_md5 = s3_server::digest::base64_encode(&ref_md5(&buf));
        payloads.push((format!("obj-{:02}", i), buf, format!("\"{}\"", exp_hex), content_md5));
    }

    let mut handles = Vec::new();
    for (key, body, exp_etag, content_md5) in payloads {
        let c = client.clone();
        let u = format!("{}/simd-md5-test/{}", url, key);
        handles.push(tokio::spawn(async move {
            let len = body.len();
            let resp = c
                .put(u)
                .header("content-length", len)
                .header("content-md5", content_md5)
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

    // Negative control: tampered Content-MD5 on a >= 64 KiB PUT must be rejected with 400 BadDigest.
    let bad_resp = client
        .put(format!("{}/simd-md5-test/bad-md5", url))
        .header("content-length", 128 * 1024)
        .header("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==")
        .body(vec![0x5Au8; 128 * 1024])
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    let bad_body = bad_resp.text().await.unwrap();
    assert!(
        bad_body.contains("<Code>BadDigest</Code>"),
        "expected BadDigest XML error for tampered Content-MD5, got {}",
        bad_body
    );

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
        16 + count as u64 + 1,
        "every PUT must be accounted for in scalar_jobs + simd_jobs, got {:?}",
        stats
    );
    assert_eq!(stats.simd_batches_16, 0, "default 8-lane cap must emit 0 16L batches");
    if detect_best_backend().max_lanes() > 1 {
        assert!(
            stats.simd_batches > 0 && stats.simd_jobs >= 2,
            "expected multi-lane SIMD batches to fire on live concurrent >=64KiB HTTP PUTs, got {:?}",
            stats
        );
    }

    handle.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_inflight_guard_drops_before_store_object_and_small_puts_do_not_inflate() {
    use reqwest::StatusCode;
    use s3_server::{start_s3_reactor, S3ServiceState};
    use std::net::SocketAddr;
    use std::time::Duration;

    // 1. Unit check: < 64 KiB expected_len never touches inflight_puts; >= 64 KiB and None do.
    let batcher = SimdMd5Batcher::new();
    let multi_lane = batcher.stats().max_lanes > 1;
    assert_eq!(batcher.inflight_puts(), 0);
    {
        let _small = batcher.enter_inflight_put_for_len(Some(4096));
        let _border = batcher.enter_inflight_put_for_len(Some(DEFAULT_MIN_BATCH_BYTES - 1));
        assert_eq!(
            batcher.inflight_puts(),
            0,
            "< 64 KiB PUTs must never inflate inflight_puts"
        );
        let _large = batcher.enter_inflight_put_for_len(Some(DEFAULT_MIN_BATCH_BYTES));
        let _unknown = batcher.enter_inflight_put_for_len(None);
        assert_eq!(
            batcher.inflight_puts(),
            if multi_lane { 2 } else { 0 }
        );
    }
    assert_eq!(batcher.inflight_puts(), 0);

    // 2. Live HTTP check: while a 128 KiB PUT is blocked waiting on `lock_key` (before
    // `store_object` / `fsync`), `_put_hash_guard` MUST already have been dropped so
    // `inflight_puts == 0` and disk-waiting requests never inflate hashing concurrency!
    let state = Arc::new(S3ServiceState::new());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(
        client
            .put(format!("{}/guard-drop-bkt", url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let b_id = state
        .engine
        .read()
        .lookup_bucket("guard-drop-bkt")
        .expect("bucket id must exist");

    // Hold the per-key lock so the incoming 128 KiB PUT finishes reading + hashing its body,
    // drops `_put_hash_guard`, and parks at `state.lock_key(b_id, "blocked-key")`.
    let key_lock = state.lock_key(b_id, "blocked-key").await;
    let payload = vec![0x42u8; 128 * 1024];
    let put_fut = {
        let c = client.clone();
        let u = format!("{}/guard-drop-bkt/blocked-key", url);
        tokio::spawn(async move {
            c.put(u)
                .header("content-length", 128 * 1024)
                .body(payload)
                .send()
                .await
                .unwrap()
        })
    };

    // Wait until the PUT has finished hashing (scalar_jobs + simd_jobs >= 1) and dropped
    // `_put_hash_guard` (`inflight_puts == 0`) while still parked on `key_lock`.
    // In `put_object`, `hash_bytes()` increments `scalar_jobs`/`simd_jobs` before returning
    // and `drop(_put_hash_guard)` executes on the next statement, so breaking on the hash
    // counter alone can race ahead of the drop on multi-core runners.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let st = state.md5_batcher.stats();
        let inflight = state.md5_batcher.inflight_puts();
        if st.scalar_jobs + st.simd_jobs >= 1 && inflight == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "PutInflightGuard must be dropped immediately after hash_bytes (before lock_key/store_object): \
             scalar_jobs={}, simd_jobs={}, inflight_puts={}",
            st.scalar_jobs,
            st.simd_jobs,
            inflight,
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert!(
        !put_fut.is_finished(),
        "PUT must still be blocked on key_lock when verifying PutInflightGuard drop"
    );
    assert_eq!(
        state.md5_batcher.inflight_puts(),
        0,
        "PutInflightGuard must be dropped immediately after hash_bytes (before lock_key/store_object)"
    );

    // Release key_lock and confirm the PUT succeeds cleanly.
    drop(key_lock);
    let resp = put_fut.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(state.md5_batcher.inflight_puts(), 0);

    handle.shutdown();
}

#[test]
#[ignore]
fn bench_simd_md5_backends_and_batcher() {
    use std::time::Instant;

    let mut rng = Rng::new(0xbe4c_0490);
    for &size in &[4096usize, 65_536, 1024 * 1024] {
        let bufs: Vec<Vec<u8>> = (0..16)
            .map(|_| {
                let mut v = vec![0u8; size];
                rng.fill_bytes(&mut v);
                v
            })
            .collect();
        let refs: Vec<&[u8]> = bufs.iter().map(|v| v.as_slice()).collect();
        let iters = match size {
            4096 => 2000usize,
            65_536 => 200usize,
            _ => 20usize,
        };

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
fn bench_async_batcher_8l_vs_16l() {
    use std::time::Instant;

    let mut rng = Rng::new(0xabcd_0490);
    for &workers in &[1usize, 4usize] {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .unwrap();
        for &size in &[4096usize, 1024 * 1024] {
            let total_ops = if size == 4096 { 4096usize } else { 192usize };
            let payloads: Vec<Bytes> = (0..64)
                .map(|_| {
                    let mut v = vec![0u8; size];
                    rng.fill_bytes(&mut v);
                    Bytes::from(v)
                })
                .collect();
            for &conc in &[1usize, 16, 64] {
                let per_task = (total_ops / conc).max(1);
                let run_cfg = |label: &str, max_lanes: Option<usize>| {
                    let batcher = max_lanes.map(|ml| {
                        SimdMd5Batcher::with_config(ml, DEFAULT_MIN_BATCH_BYTES, DEFAULT_SLICE_BLOCKS, workers)
                    });
                    let t0 = Instant::now();
                    let lats_us: Vec<u64> = rt.block_on(async {
                        let bar = Arc::new(tokio::sync::Barrier::new(conc));
                        let mut hs = Vec::with_capacity(conc);
                        for i in 0..conc {
                            let p = payloads[i % payloads.len()].clone();
                            let b = batcher.clone();
                            let bar = Arc::clone(&bar);
                            hs.push(tokio::spawn(async move {
                                let mut local = Vec::with_capacity(per_task);
                                bar.wait().await;
                                for _ in 0..per_task {
                                    let ts = Instant::now();
                                    let _d = match b {
                                        Some(ref batch) => {
                                            let g = batch.enter_inflight_put_for_len(Some(p.len()));
                                            if conc > 1 {
                                                // Simulates `read_body_admitted().await` in real `put_object`.
                                                tokio::task::yield_now().await;
                                            }
                                            let d = batch.hash_bytes(&p).await;
                                            drop(g);
                                            d
                                        }
                                        None => {
                                            if conc > 1 {
                                                tokio::task::yield_now().await;
                                            }
                                            ref_md5(&p)
                                        }
                                    };
                                    local.push(ts.elapsed().as_micros() as u64);
                                }
                                local
                            }));
                        }
                        let mut all = Vec::with_capacity(per_task * conc);
                        for h in hs {
                            all.extend(h.await.unwrap());
                        }
                        all
                    });
                    let dt = t0.elapsed().as_secs_f64();
                    let mut sorted = lats_us;
                    sorted.sort_unstable();
                    let p50 = sorted[sorted.len() / 2] as f64 / 1000.0;
                    let p99 = sorted[(sorted.len() * 99) / 100] as f64 / 1000.0;
                    let ops = (per_task * conc) as f64 / dt;
                    let extra = match batcher {
                        Some(ref b) => {
                            let st = b.stats();
                            format!(
                                "backend={} simd_jobs={} scalar_jobs={} batches={}(4L={},8L={},16L={})",
                                st.backend,
                                st.simd_jobs,
                                st.scalar_jobs,
                                st.simd_batches,
                                st.simd_batches_4,
                                st.simd_batches_8,
                                st.simd_batches_16
                            )
                        }
                        None => "md-5-scalar".to_string(),
                    };
                    println!(
                        "N={} size={:7} c={:2} {:<6}: {:8.0} ops/s  p50={:6.2}ms  p99={:6.2}ms  [{}]",
                        workers, size, conc, label, ops, p50, p99, extra
                    );
                };
                run_cfg("scalar", None);
                run_cfg("8-lane", Some(8));
                run_cfg("16-lane", Some(16));
            }
        }
    }
}

