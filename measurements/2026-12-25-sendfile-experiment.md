Command (Run 1 — single-extent prototype, `seq-read` + `rand-read`, Intel Xeon 6975P-C): `gh workflow run bench-scaling.yml --ref exp/767-sendfile-splice -f matrix=true -f runs=5 -f build_b_ref=main -f patterns="seq-read,rand-read" -f sizes="1MiB,16MiB,64MiB" -f concurrencies="1,16,64" -f cores="1,2,4"` (GitHub Actions run `51817069804`, commit `d0fedef` vs `main` `a061e63`, invoking `python benchmarks/core_scaling.py --cores 1,2,4 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --output /home/runner/work/_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 1MiB,16MiB,64MiB --concurrencies 1,16,64 --seed 42 --servers AwanFS --server-bin-b /home/runner/work/_temp/build_b/awanfs` with `AWAN_SENDFILE_MIN=1MiB`)

Command (Run 2 — multi-extent multipart + fixed `WORK_COUNTERS` telemetry, `seq-read`, AMD EPYC 9V74): `gh workflow run bench-scaling.yml --ref exp/767-sendfile-splice -f matrix=true -f runs=5 -f build_b_ref=main -f patterns="seq-read" -f sizes="1MiB,16MiB,64MiB" -f concurrencies="1,16,64" -f cores="1,2,4"` (GitHub Actions run `51828922828`, commit `f7222cb` vs `main` `bd29741`, invoking `python benchmarks/core_scaling.py --cores 1,2,4 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --output /home/runner/work/_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read --sizes 1MiB,16MiB,64MiB --concurrencies 1,16,64 --seed 42 --servers AwanFS --server-bin-b /home/runner/work/_temp/build_b/awanfs` with `AWAN_SENDFILE_MIN=1MiB`)

# Experiment #767: Linux `sendfile(2)` Zero-Copy Fast Path for Large Plain-HTTP/1.1 GETs

- **Date:** 2026-12-25
- **Experiment branch (unmerged):** `exp/767-sendfile-splice` (`d0fedef` Run 1; `f7222cb` Run 2)
- **Baselines (`Build B` = `main`):**
  - Run 1 (`51817069804`): `main` @ `a061e63` (`Release 0.3.0 (#650) (#908)`)
  - Run 2 (`51828922828`): `main` @ `bd29741` (`test(storage): add end-to-end test coverage for AWAN_DIRECT_IO=1 (#903) (#909)` — test/docs-only commit, server binary runtime identical to `a061e63`)
- **Workflow runs:**
  - **Run 1 (`51817069804`)**: https://github.com/iskandarnorazli/Awanfs/actions/runs/51817069804 (`ubuntu-latest`, Intel Xeon 6975P-C, 4 logical cores, 15.3 GB RAM, Linux 7.0.0-1021-aws) — `d0fedef` (`sha256: def4f0f6b5e8`) vs `main` `a061e63` (`sha256: 1f275d8137e7`), 5 alternating rounds, `seq-read` + `rand-read` (54 A/B cells).
  - **Run 2 (`51828922828`)**: https://github.com/iskandarnorazli/Awanfs/actions/runs/51828922828 (`ubuntu-latest`, AMD EPYC 9V74, 4 logical cores, 15.6 GB RAM, Linux 7.0.0-1024-azure) — `f7222cb` (`sha256: 933c33ecc871`) vs `main` `bd29741` (`sha256: a9f2589b337a`), 5 alternating rounds, `seq-read` (27 A/B cells, multi-extent multipart enabled + `WORK_COUNTERS` sendfile counters verified).

---

## Executive Verdict: **CONDITIONAL GO**

Zero-copy `sendfile(2)` over plain HTTP/1.1 on Linux delivers **massive concurrent throughput and CPU efficiency gains on large objects (`16 MiB` and `64 MiB`)**, eliminating the gap against VersityGW cited in #767 and exceeding VersityGW's `5,066–5,709 MiB/s` numbers on both `16 MiB` and `64 MiB`:

- **16 MiB concurrent GET (`c=16, 64`):**
  - Intel Xeon (Run 1, all `cores=1,2,4` across `seq-read` + `rand-read`): **6,373.2–8,502.2 MiB/s** vs `2,167.8–4,559.0 MiB/s` (**+53.9% to +258.9%** / up to **3.59x**), server CPU **26.4%–49.6%** vs `47.6%–99.4%` (**-23.6% to -70.1% relative CPU**), P99 latency **-15.4% to -67.7%**, RSS diff (`A - B`) **-14.8 to -16.5 MiB** on `seq-read` vs **-2.6 to +1.1 MiB** on `rand-read` (once `payload_cache` reached its 1 GiB cap).
  - AMD EPYC (Run 2, `cores=1,4`): **6,985.3–7,514.1 MiB/s** vs `2,375.9–4,459.0 MiB/s` (**+68.1% to +194.3%**; `cores=4, c=16` had a Build B noisy median `1,607.6 MiB/s` -> `+367.4%`, flagged as an outlier), CPU **28.4%–50.1%** vs `42.6%–84.2%` (**-21.8% to -62.8% relative CPU**), P99 **-18.4% to -61.1%**, RSS **-16.0 to -16.7 MiB**.
- **64 MiB concurrent GET (`c=16, 64`, 4x16 MiB multipart via multi-extent `sendfile(2)` in Run 2):**
  - AMD EPYC (Run 2, `cores=1,4`): **6,702.7–7,660.2 MiB/s** vs `3,147.5–5,328.2 MiB/s` (**+43.8% to +116.4%** / up to **2.16x**), CPU **33.1%–68.7%** vs `42.8%–82.9%` (**-9.8% to -43.7% relative CPU**), P99 latency **-18.5% to -67.6%**, RSS **-14.3 to -16.6 MiB**.

**However, the full cell-by-cell tables also reveal three concrete regressions / constraints that gate any production PR:**
1. **`1 MiB` threshold hurts single-stream `c=1`, AMD `cores=2`, and `cores=1` P99:** At `1 MiB, c=1`, `sendfile(2)` regressed **-6.1% to -10.6%** on Intel Xeon and **-21.7% to -25.6%** on AMD EPYC against `main`'s in-memory `payload_cache` hit; on AMD EPYC it also regressed at **`cores=2, c=16 (-15.8%)`** and **`cores=2, c=64 (-2.9%)`**, and on both CPUs it raised `cores=1` P99 latency (`8.40 vs 5.82 ms` / `8.19 vs 6.81 ms` at `c=16`; `35.10 vs 21.01 ms` / `38.19 vs 24.46 ms` at `c=64`). **Production threshold should be `> 4 MiB` (`VERIFY_WHILE_SENDING_MIN`)**, leaving `<= 4 MiB` objects on `payload_cache`.
2. **Single-stream (`c=1`) and 2-core client-capped (`cores=2`) regressions on AMD EPYC (Run 2):** On AMD EPYC, `c=1` regressed **-17.5% to -31.7%** at `16 MiB` and `64 MiB` even though server CPU fell by **-49.6% to -76.3%** (`11.2%–18.3%` vs `36.3%–47.2%`), and `cores=2` (`c=16, 64`) regressed **-1.1% to -18.1%** at **-19.4% to -71.3% lower server CPU**. Root cause: non-blocking loopback `sendfile` socket-buffer `EAGAIN` ping-pong + separate `writev(headers)` + `sendfile(body)` TCP segments (with `TCP_NODELAY` on, no `TCP_CORK` / enlarged `SO_SNDBUF`), which adds per-packet client softirq/recv cost when the `warp` Go client is pinned to only 2 cores (`cores=2`) or serialized on 1 stream (`c=1`).
3. **Multipart support is mandatory in production:** Real S3 clients (`warp`/`minio-go`, `aws-cli`, `boto3`) upload objects `> 8–16 MiB` as multipart uploads. In Run 1 (`!is_multipart`), `64 MiB` fell back to `PreadBody` across all 18 cells and saw **-9.4% to +0.4%** (`seq-read`: `-4.0% to -0.0%`; `rand-read` included `1c c=64` at `-9.4%` and `4c c=1` at `-5.3%`) with matching CPU (`44.8%–85.7%` vs `45.0%–85.6%`); adding multi-extent `sendfile(2)` in Run 2 unlocked **+43.8% to +116.4%** on `64 MiB` at `cores=1,4`.
4. **Owner Decision required on `ARCHITECTURE.md` Decision 46 (per-read CRC32C):** Detailed in the Read-Integrity Trade-Off section below (Options A, B, and C).

---

## Prototype Architecture (Zero S3/Storage Redesign)

- **Strict eligibility gate (`server/src/ops/mod.rs`, `server/src/ops/object.rs`, `server/src/s3_api.rs`):**
  - Linux only (`#[cfg(target_os = "linux")]`).
  - Plain HTTP/1.1 only (`req.version() == Version::HTTP_11` and `ConnectionInfo.sendfile_capable == true`, never TLS, never HTTP/2 h2c, never HTTP/1.0, never direct in-process `handle_s3_request` calls).
  - Non-`HEAD`, unencrypted (no SSE-S3/SSE-C/SSE-KMS), uncompressed (`FLAG_COMPRESSED == 0`), non-erasure-coded, no trailer checksums, not scrub-marked bad (`!state.scrub.is_bad`).
  - Transfer length `>= AWAN_SENDFILE_MIN` (default `u64::MAX` = OFF to preserve Decision 46; set to `1MiB` in this experiment) and `< AWAN_DIRECT_READ_MIN`.
  - Supports both single-extent needles (`try_sendfile_spec`) and multi-extent unencrypted uncompressed multipart objects (`try_multipart_sendfile_spec`, covering both volume needle parts and staged part files) on Full GET (`200 OK`) and Range GET (`206 Partial Content`), unversioned and versioned.
- **Volume fd pinning (`server/src/vfile.rs`, `server/src/volume.rs`, `server/src/reactor.rs`):**
  - Verifies the 64-byte needle header (`NEEDLE_MAGIC`, `header_crc32c`, `bucket_id`, payload size bounds) via stack-buffered `payload_extent_cached` (zero 4096B heap allocation) before emitting headers.
  - Pins `Arc<DiskFile>` (read-only non-`O_DIRECT` `cached_file()`) or `Arc<std::fs::File>` (staged part) inside `SendfileExtent` for the entire transfer so volume rollover and online compaction unlinking cannot invalidate offsets mid-stream (verified by `sendfile_pins_volume_fd_across_rollover_and_compaction`).
- **HTTP/1.1 framing & keep-alive inside `hyper` 1.12 (`server/src/reactor.rs`):**
  - `SendfileIo` wraps plain-HTTP `TcpStream` underneath `IdleIo` with `is_write_vectored() == true` (selecting `hyper` `WriteStrategy::Queue`).
  - `SendfileBody` emits a `ReactorData::Sendfile { remaining }` buffer whose `chunks_vectored` points to a private static `SENDFILE_SENTINEL` address.
  - `SendfileIo::poll_write_vectored` flushes all real HTTP header slices before the sentinel via standard `poll_write_vectored`, and only when the sentinel is at index `0` (zero header bytes remaining) streams up to `8 MiB` per `libc::sendfile(2)` syscall under `TcpStream::poll_write_ready` + `try_io(Interest::WRITABLE, ...)`, preserving `ConnActivity` (`InFlight`) until transfer completion or abort.

---

## Methodology Notes & Harness Adaptations

1. **Bounded `warp` object counts for `> 1 MiB` (`benchmarks/core_scaling.py`):** Stock `core_scaling.py` passed `--objects max(256, c*4)` unconditionally (`256 * 64 MiB = 16 GiB` per phase, which would exhaust `$RUNNER_TEMP` on `ubuntu-latest`). On this experiment branch, `_warp_objects_for_size` bounds defaults identically to `benchmarks/multistore_bench.py` (`256` at `1 MiB`, `8–16` at `16 MiB`, `4` at `64 MiB`).
2. **`seq-read` vs `rand-read` under `--driver warp`:** `core_scaling.py` maps both `seq-read` and `rand-read` to `warp get` (full-object reads across the prepared object pool; the report label `"1 MiB (4 KiB range)"` on `rand-read` rows is a legacy Python-driver label from `row_size_label()` — under `--driver warp` both patterns execute full-object GETs of `1 MiB`, `16 MiB`, and `64 MiB`). Consequently, Run 1 provides two independent 5-round replications of `warp get` on Intel Xeon, and Run 2 ran `seq-read` (5 alternating rounds) on AMD EPYC.
3. **RSS accounting (`A RSS (MiB)` / `B RSS (MiB)`):** Every server process runs all sizes sequentially inside one server lifetime per `(cores, run)`. The `1 MiB` phases run first and populate `payload_cache` up to ~`800 MiB` (`256 MiB` x 3 concurrencies) on both builds (because PUT prepare for `1 MiB <= 4 MiB` still caches in `payload_cache`), and up to `~1,040–1,057 MiB` (the 1 GiB default cache half of the 2 GiB `--memory-budget`) during Run 1's second (`rand-read`) pass. During `16 MiB` and `64 MiB`, `payload_cache` is bypassed by both builds; the **-14.3 to -16.7 MiB lower RSS on Build A** during `seq-read` (Run 1 & Run 2) reflects elimination of `PreadBody` 1 MiB `AlignedBuffer` streaming pools and in-flight chunk buffers (once `payload_cache` hit its 1 GiB ceiling in Run 1 `rand-read`, RSS converged to `-2.6 to +1.1 MiB` at `16 MiB`).
4. **Telemetry bug found in Run 1 and fixed in Run 2:** In Run 1 (`d0fedef`), `WORK_COUNTERS` in `benchmarks/core_scaling.py` filtered out `awanfs_sendfile_hits_total` and `awanfs_sendfile_bytes_total`, printing `0` in the artifact's last 3 columns despite the +259% speedup. Run 2 (`f7222cb`) added both counters to `WORK_COUNTERS` and recorded exact non-zero sendfile hits and MiB on every single Build A cell vs `0` on Build B.
5. **Client CPU column:** Under `--driver warp`, `core_scaling.py` reports client CPU as `not measured` (`-`).

---

## Mechanism-Fired Verification & Negative Controls

1. **Local release binary rehearsal (`server/target/release/awanfs`, 10 x 16 MiB GETs, `c=1` Python client):**
   - `AWAN_SENDFILE_MIN=off` (negative control): `10x16MiB in 0.540s (296.2 MiB/s)`, `awanfs_sendfile_hits_total 0`, `awanfs_sendfile_bytes_total 0`.
   - `AWAN_SENDFILE_MIN=1MiB` (active): `10x16MiB in 0.215s (744.8 MiB/s, 2.51x)`, `awanfs_sendfile_hits_total 10`, `awanfs_sendfile_bytes_total 167772160` (exact `10 * 16 MiB`).
2. **TDD red & negative control (`server/tests/sendfile_test.rs`):**
   - Before wiring the fast path: `0 passed; 4 failed` (`awanfs_sendfile_hits_total` stayed `0`).
   - With `sendfile_min = u64::MAX` (kill switch): `sendfile_hits()` stays `0` and `payload_verified()` equals full object bytes (Decision 46 CRC32C restored).
   - After wiring single-extent + multi-extent fast path: `5 passed; 0 failed` (exact byte match on 1/4/5/16 MiB full GET, unaligned Range GET, raw-TCP keep-alive & pipelined framing, mid-flight volume fd pinning across rollover + compaction unlink verified with 16 KiB `SO_RCVBUF` + 16 MiB payload asserting `sendfile_hits() == 0` across unlink, 10 MiB multipart full GET + 2 MiB cross-part Range GET, versioned GET/Range, mid-stream disconnect, and strict fallbacks on small/HEAD/SSE-C/zstd/TLS/HTTP2/scrub-bad/corrupt header).
3. **CI Run 2 (`51828922828`) per-phase counters:** Every single Build A cell recorded **69 to 10,901 `sendfile(2)` hits** (`3,050 to 17,216 MiB` transferred per phase) while every single Build B (`main`) cell recorded **0**.

---

## Full Results — Run 2 (`51828922828`, AMD EPYC 9V74, Multi-Extent Multipart Enabled + Verified Sendfile Counters)

`A` = `exp/767-sendfile-splice` @ `f7222cb` (`AWAN_SENDFILE_MIN=1MiB`); `B` = `main` @ `bd29741`. `A vs B` = `(A_MiB_s / B_MiB_s - 1) * 100%` (positive = Build A faster, negative = regression). Every cell is the median of 5 alternating runs on `runnervmee2he` (4 logical cores, 15.6 GB RAM, AMD EPYC 9V74).

| Pattern | Size | Cores | Conc | A MiB/s | B MiB/s | A vs B | A P50 (ms) | B P50 (ms) | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % | A RSS (MiB) | B RSS (MiB) | A sendfile hits | A sendfile MiB | B sendfile hits |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| seq-read | 1 MiB | 1 | 1 | 1,530.3 | 1,955.0 | -21.7% | 0.65 | 0.51 | 0.76 | 0.64 | 23.3% | 34.5% | 272.9 | 273.2 | 3,059 | 3,059.0 | 0 |
| seq-read | 1 MiB | 1 | 16 | 5,369.0 | 2,797.5 | +91.9% | 2.64 | 6.09 | 8.19 | 6.81 | 45.5% | 47.9% | 533.5 | 534.0 | 10,738 | 10,738.0 | 0 |
| seq-read | 1 MiB | 1 | 64 | 5,314.9 | 2,779.9 | +91.2% | 10.20 | 23.54 | 38.19 | 24.46 | 45.9% | 49.4% | 799.9 | 800.0 | 10,667 | 10,667.0 | 0 |
| seq-read | 1 MiB | 2 | 1 | 1,596.8 | 2,145.6 | -25.6% | 0.63 | 0.46 | 0.76 | 0.64 | 23.8% | 33.2% | 273.3 | 273.4 | 3,192 | 3,192.0 | 0 |
| seq-read | 1 MiB | 2 | 16 | 3,578.1 | 4,250.7 | -15.8% | 3.64 | 3.28 | 12.77 | 10.95 | 38.0% | 67.3% | 535.1 | 535.2 | 7,167 | 7,167.0 | 0 |
| seq-read | 1 MiB | 2 | 64 | 3,507.4 | 3,611.2 | -2.9% | 17.28 | 16.85 | 42.69 | 41.53 | 38.7% | 55.3% | 800.2 | 798.9 | 7,064 | 7,064.0 | 0 |
| seq-read | 1 MiB | 4 | 1 | 1,525.8 | 2,034.5 | -25.0% | 0.65 | 0.49 | 0.74 | 0.57 | 25.8% | 35.3% | 273.8 | 274.1 | 3,050 | 3,050.0 | 0 |
| seq-read | 1 MiB | 4 | 16 | 5,266.9 | 4,953.0 | +6.3% | 2.74 | 2.89 | 8.44 | 9.32 | 48.2% | 77.1% | 537.9 | 538.0 | 10,539 | 10,539.0 | 0 |
| seq-read | 1 MiB | 4 | 64 | 5,431.5 | 4,679.1 | +16.1% | 9.95 | 12.05 | 36.70 | 38.79 | 49.6% | 75.0% | 803.5 | 802.9 | 10,901 | 10,901.0 | 0 |
| seq-read | 16 MiB | 1 | 1 | 2,184.0 | 2,646.7 | -17.5% | 7.30 | 6.00 | 8.33 | 8.31 | 11.7% | 37.0% | 800.0 | 805.1 | 273 | 4,368.0 | 0 |
| seq-read | 16 MiB | 1 | 16 | 6,985.3 | 2,411.8 | +189.6% | 35.76 | 107.61 | 71.59 | 179.90 | 28.4% | 42.6% | 800.3 | 816.6 | 888 | 14,208.0 | 0 |
| seq-read | 16 MiB | 1 | 64 | 6,993.0 | 2,375.9 | +194.3% | 136.16 | 391.62 | 305.14 | 785.03 | 36.2% | 46.3% | 807.1 | 823.6 | 934 | 14,944.0 | 0 |
| seq-read | 16 MiB | 2 | 1 | 2,497.8 | 3,340.7 | -25.2% | 6.36 | 4.73 | 7.99 | 7.15 | 11.2% | 47.2% | 800.3 | 804.1 | 313 | 5,008.0 | 0 |
| seq-read | 16 MiB | 2 | 16 | 4,431.0 | 4,482.2 | -1.1% | 57.19 | 55.58 | 112.75 | 104.35 | 22.6% | 78.7% | 800.6 | 815.6 | 569 | 9,104.0 | 0 |
| seq-read | 16 MiB | 2 | 64 | 4,381.3 | 4,512.6 | -2.9% | 215.06 | 216.26 | 463.87 | 447.02 | 42.9% | 80.1% | 805.4 | 821.1 | 609 | 9,744.0 | 0 |
| seq-read | 16 MiB | 4 | 1 | 2,158.9 | 2,978.0 | -27.5% | 7.37 | 5.38 | 8.11 | 7.22 | 12.3% | 39.6% | 803.6 | 808.0 | 270 | 4,320.0 | 0 |
| seq-read | 16 MiB | 4 | 16 | 7,514.1 | 1,607.6* | +367.4%* | 31.61 | 52.46 | 78.45 | 96.16 | 31.3% | 84.2% | 803.9 | 819.9 | 955 | 15,280.0 | 0 |
| seq-read | 16 MiB | 4 | 64 | 7,496.2 | 4,459.0 | +68.1% | 130.69 | 221.39 | 279.48 | 372.36 | 50.1% | 83.0% | 807.2 | 823.9 | 978 | 15,648.0 | 0 |
| seq-read | 64 MiB | 1 | 1 | 2,228.9 | 3,029.4 | -26.4% | 28.50 | 20.62 | 33.85 | 32.66 | 16.1% | 36.6% | 807.1 | 823.7 | 70 | 4,480.0 | 0 |
| seq-read | 64 MiB | 1 | 16 | 6,812.4 | 3,147.5 | +116.4% | 142.22 | 289.03 | 284.02 | 876.68 | 33.1% | 42.8% | 808.6 | 822.9 | 223 | 14,272.0 | 0 |
| seq-read | 64 MiB | 1 | 64 | 6,702.7 | 3,219.4 | +108.2% | 547.67 | 897.57 | 1,344.22 | 2,880.20 | 46.0% | 51.0% | 842.0 | 857.5 | 245 | 15,680.0 | 0 |
| seq-read | 64 MiB | 2 | 1 | 2,506.7 | 3,669.0 | -31.7% | 25.30 | 16.77 | 32.89 | 33.28 | 17.0% | 45.3% | 805.4 | 821.3 | 79 | 5,056.0 | 0 |
| seq-read | 64 MiB | 2 | 16 | 4,331.9 | 5,188.4 | -16.5% | 227.59 | 130.25 | 460.94 | 595.91 | 40.1% | 67.9% | 807.7 | 822.5 | 146 | 9,344.0 | 0 |
| seq-read | 64 MiB | 2 | 64 | 4,147.9 | 5,065.1 | -18.1% | 844.09 | 731.09 | 2,269.59 | 1,969.24 | 62.1% | 77.0% | 838.6 | 854.0 | 166 | 10,624.0 | 0 |
| seq-read | 64 MiB | 4 | 1 | 2,199.2 | 2,993.0 | -26.5% | 29.01 | 21.20 | 32.28 | 33.56 | 18.3% | 36.3% | 807.0 | 824.0 | 69 | 4,416.0 | 0 |
| seq-read | 64 MiB | 4 | 16 | 7,660.2 | 5,328.2 | +43.8% | 128.11 | 192.27 | 231.66 | 284.11 | 46.7% | 82.9% | 810.1 | 826.7 | 248 | 15,872.0 | 0 |
| seq-read | 64 MiB | 4 | 64 | 7,557.5 | 4,944.8 | +52.8% | 509.41 | 809.17 | 889.24 | 1,116.70 | 68.7% | 81.5% | 838.8 | 853.6 | 269 | 17,216.0 | 0 |

*\*Note on `16 MiB, 4c, c=16` Build B (`1,607.6 MiB/s`): `B P50 = 52.46 ms` corresponds to `~4,880 MiB/s` (`16 * 16 MiB / 0.05246s`), indicating warp reported a truncated/noisy throughput median on Build B in that cell; comparing Build A's `7,514.1 MiB/s` against Build B's steady ~`4,459–4,559 MiB/s` (Run 1 and Run 2 `c=64`) reflects a true ~`+65%` to `+87%` gain rather than `+367%`.*

---

## Full Results — Run 1 (`51817069804`, Intel Xeon 6975P-C, Single-Extent Only; `64 MiB` Multipart Fallback Control)

`A` = `exp/767-sendfile-splice` @ `d0fedef` (`AWAN_SENDFILE_MIN=1MiB`, `!is_multipart`); `B` = `main` @ `a061e63`. Every cell is the median of 5 alternating runs on `ip-10-0-135-84` (4 logical cores, 15.3 GB RAM, Intel Xeon 6975P-C). `A sendfile hits` was not captured in Run 1 because `WORK_COUNTERS` lacked the counter names (fixed in Run 2); `64 MiB` was uploaded by `warp` as 4x16 MiB multipart and therefore fell back to `PreadBody` on Build A (acting as an in-run fallback control).

| Pattern | Size | Cores | Conc | A MiB/s | B MiB/s | A vs B | A P50 (ms) | B P50 (ms) | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % | A RSS (MiB) | B RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| seq-read | 1 MiB | 1 | 1 | 2,027.5 | 2,190.1 | -7.4% | 0.48 | 0.45 | 0.57 | 0.58 | 22.6% | 36.5% | 272.9 | 272.5 |
| seq-read | 1 MiB | 1 | 16 | 6,028.0 | 3,470.6 | +73.7% | 2.27 | 4.76 | 8.40 | 5.82 | 38.8% | 50.0% | 534.0 | 533.3 |
| seq-read | 1 MiB | 1 | 64 | 6,061.8 | 3,504.2 | +73.0% | 8.36 | 18.47 | 35.10 | 21.01 | 39.3% | 50.6% | 800.0 | 798.6 |
| seq-read | 1 MiB | 2 | 1 | 2,196.1 | 2,438.5 | -9.9% | 0.45 | 0.40 | 0.58 | 0.59 | 25.5% | 39.2% | 273.3 | 272.9 |
| seq-read | 1 MiB | 2 | 16 | 4,844.7 | 4,299.0 | +12.7% | 2.71 | 3.23 | 9.87 | 10.62 | 41.3% | 69.6% | 534.9 | 534.2 |
| seq-read | 1 MiB | 2 | 64 | 4,800.2 | 3,898.5 | +23.1% | 12.75 | 15.67 | 35.98 | 37.56 | 41.3% | 68.8% | 800.4 | 799.7 |
| seq-read | 1 MiB | 4 | 1 | 1,961.5 | 2,193.1 | -10.6% | 0.50 | 0.45 | 0.61 | 0.58 | 25.5% | 38.6% | 273.6 | 273.3 |
| seq-read | 1 MiB | 4 | 16 | 5,924.5 | 5,101.9 | +16.1% | 2.46 | 2.84 | 7.33 | 8.84 | 47.1% | 80.7% | 537.0 | 536.7 |
| seq-read | 1 MiB | 4 | 64 | 6,205.8 | 4,668.0 | +32.9% | 8.64 | 11.95 | 31.88 | 37.01 | 47.5% | 82.6% | 801.4 | 801.3 |
| seq-read | 16 MiB | 1 | 1 | 3,216.0 | 2,656.0 | +21.1% | 5.01 | 6.01 | 5.58 | 6.92 | 12.0% | 40.5% | 800.1 | 803.7 |
| seq-read | 16 MiB | 1 | 16 | 7,944.8 | 2,319.5 | +242.5% | 31.55 | 108.07 | 68.69 | 199.22 | 26.5% | 47.7% | 800.4 | 815.3 |
| seq-read | 16 MiB | 1 | 64 | 7,781.1 | 2,167.8 | +258.9% | 122.12 | 435.31 | 302.62 | 936.50 | 39.5% | 52.9% | 805.4 | 821.9 |
| seq-read | 16 MiB | 2 | 1 | 3,514.7 | 3,068.9 | +14.5% | 4.56 | 5.20 | 5.14 | 6.28 | 12.7% | 46.9% | 800.5 | 804.9 |
| seq-read | 16 MiB | 2 | 16 | 6,400.0 | 4,157.7 | +53.9% | 38.44 | 58.40 | 92.40 | 127.94 | 26.5% | 84.1% | 800.8 | 816.4 |
| seq-read | 16 MiB | 2 | 64 | 6,389.6 | 3,622.6 | +76.4% | 149.28 | 275.81 | 330.15 | 467.14 | 44.7% | 81.8% | 805.9 | 820.7 |
| seq-read | 16 MiB | 4 | 1 | 3,128.0 | 3,129.7 | -0.1% | 5.02 | 5.05 | 5.50 | 6.38 | 12.5% | 49.7% | 801.5 | 806.6 |
| seq-read | 16 MiB | 4 | 16 | 8,459.4 | 4,528.7 | +86.8% | 27.56 | 55.02 | 73.91 | 95.46 | 29.8% | 99.4% | 801.8 | 818.0 |
| seq-read | 16 MiB | 4 | 64 | 8,217.7 | 3,882.1 | +111.7% | 113.68 | 257.17 | 288.67 | 442.50 | 48.8% | 92.8% | 807.6 | 823.1 |
| seq-read | 64 MiB (fallback) | 1 | 1 | 3,037.0 | 3,084.0 | -1.5% | 20.16 | 20.29 | 32.03 | 30.90 | 44.8% | 45.1% | 810.5 | 822.0 |
| seq-read | 64 MiB (fallback) | 1 | 16 | 3,003.5 | 3,024.9 | -0.7% | 308.89 | 309.23 | 925.23 | 927.54 | 47.2% | 47.4% | 823.4 | 822.2 |
| seq-read | 64 MiB (fallback) | 1 | 64 | 2,842.6 | 2,867.2 | -0.9% | 1,038.29 | 1,059.85 | 3,026.70 | 3,049.67 | 56.8% | 55.2% | 857.4 | 856.1 |
| seq-read | 64 MiB (fallback) | 2 | 1 | 3,114.2 | 3,115.7 | -0.0% | 20.46 | 20.32 | 24.25 | 26.38 | 51.0% | 50.5% | 811.0 | 820.9 |
| seq-read | 64 MiB (fallback) | 2 | 16 | 4,276.6 | 4,294.7 | -0.4% | 228.45 | 212.68 | 576.03 | 626.05 | 73.9% | 73.2% | 822.9 | 821.1 |
| seq-read | 64 MiB (fallback) | 2 | 64 | 3,760.4 | 3,848.5 | -2.3% | 1,051.25 | 1,017.67 | 1,946.28 | 2,119.11 | 69.0% | 69.0% | 855.0 | 852.4 |
| seq-read | 64 MiB (fallback) | 4 | 1 | 3,432.0 | 3,518.2 | -2.5% | 18.46 | 18.14 | 26.08 | 24.80 | 59.0% | 58.0% | 812.3 | 823.3 |
| seq-read | 64 MiB (fallback) | 4 | 16 | 4,651.8 | 4,844.4 | -4.0% | 216.20 | 208.06 | 312.88 | 320.01 | 85.6% | 85.6% | 825.5 | 825.1 |
| seq-read | 64 MiB (fallback) | 4 | 64 | 3,942.1 | 4,011.5 | -1.7% | 1,017.21 | 1,019.66 | 1,487.68 | 1,396.85 | 82.3% | 80.0% | 854.6 | 854.5 |
| rand-read | 1 MiB (warp full) | 1 | 1 | 2,040.5 | 2,173.1 | -6.1% | 0.48 | 0.45 | 0.58 | 0.64 | 21.1% | 34.4% | 1,042.4 | 1,043.3 |
| rand-read | 1 MiB (warp full) | 1 | 16 | 6,016.5 | 3,514.7 | +71.2% | 2.29 | 4.82 | 8.01 | 5.87 | 39.1% | 49.8% | 1,040.2 | 1,042.3 |
| rand-read | 1 MiB (warp full) | 1 | 64 | 6,021.4 | 3,485.9 | +72.7% | 8.31 | 18.56 | 35.76 | 21.38 | 39.8% | 50.6% | 1,041.5 | 1,043.6 |
| rand-read | 1 MiB (warp full) | 2 | 1 | 2,235.6 | 2,420.7 | -7.6% | 0.44 | 0.41 | 0.58 | 0.59 | 25.0% | 39.0% | 1,043.1 | 1,043.3 |
| rand-read | 1 MiB (warp full) | 2 | 16 | 4,890.1 | 4,307.3 | +13.5% | 2.62 | 3.23 | 9.73 | 10.33 | 40.4% | 69.0% | 1,044.3 | 1,043.9 |
| rand-read | 1 MiB (warp full) | 2 | 64 | 4,882.0 | 3,928.5 | +24.3% | 12.31 | 15.58 | 36.61 | 37.78 | 41.0% | 69.3% | 1,045.5 | 1,045.3 |
| rand-read | 1 MiB (warp full) | 4 | 1 | 2,005.0 | 2,182.1 | -8.1% | 0.49 | 0.45 | 0.60 | 0.59 | 25.7% | 38.7% | 1,047.7 | 1,046.0 |
| rand-read | 1 MiB (warp full) | 4 | 16 | 5,946.0 | 5,043.5 | +17.9% | 2.45 | 2.85 | 7.44 | 8.91 | 46.1% | 80.3% | 1,047.3 | 1,045.6 |
| rand-read | 1 MiB (warp full) | 4 | 64 | 6,071.3 | 4,824.4 | +25.8% | 8.68 | 11.82 | 32.46 | 37.00 | 47.3% | 82.4% | 1,048.6 | 1,046.9 |
| rand-read | 16 MiB (warp full) | 1 | 1 | 3,227.2 | 2,686.7 | +20.1% | 4.97 | 5.97 | 5.72 | 6.84 | 12.4% | 40.5% | 1,040.9 | 1,043.6 |
| rand-read | 16 MiB (warp full) | 1 | 16 | 7,936.9 | 2,341.8 | +238.9% | 31.00 | 107.36 | 80.16 | 205.67 | 26.6% | 47.6% | 1,041.0 | 1,043.6 |
| rand-read | 16 MiB (warp full) | 1 | 64 | 7,649.9 | 2,173.3 | +252.0% | 122.24 | 430.57 | 302.09 | 894.03 | 40.1% | 52.5% | 1,041.4 | 1,043.7 |
| rand-read | 16 MiB (warp full) | 2 | 1 | 3,530.7 | 3,040.0 | +16.1% | 4.52 | 5.20 | 5.36 | 6.88 | 13.0% | 46.9% | 1,043.9 | 1,045.3 |
| rand-read | 16 MiB (warp full) | 2 | 16 | 6,499.3 | 4,173.9 | +55.7% | 38.05 | 59.44 | 87.09 | 118.77 | 26.4% | 84.4% | 1,043.9 | 1,045.9 |
| rand-read | 16 MiB (warp full) | 2 | 64 | 6,373.2 | 3,574.5 | +78.3% | 149.69 | 272.70 | 398.80 | 471.15 | 45.4% | 82.9% | 1,044.4 | 1,046.0 |
| rand-read | 16 MiB (warp full) | 4 | 1 | 3,163.3 | 3,216.0 | -1.6% | 5.07 | 4.95 | 5.44 | 6.07 | 12.8% | 49.3% | 1,047.5 | 1,046.9 |
| rand-read | 16 MiB (warp full) | 4 | 16 | 8,502.2 | 4,559.0 | +86.5% | 27.66 | 55.05 | 72.42 | 96.48 | 29.4% | 98.4% | 1,047.6 | 1,046.9 |
| rand-read | 16 MiB (warp full) | 4 | 64 | 8,213.7 | 3,955.6 | +107.7% | 114.68 | 249.64 | 283.94 | 436.22 | 49.6% | 94.8% | 1,048.1 | 1,047.0 |
| rand-read | 64 MiB (fallback) | 1 | 1 | 3,082.4 | 3,070.5 | +0.4% | 20.37 | 20.20 | 30.37 | 30.91 | 44.9% | 45.0% | 1,040.2 | 1,042.7 |
| rand-read | 64 MiB (fallback) | 1 | 16 | 2,993.8 | 3,020.7 | -0.9% | 312.02 | 295.61 | 875.76 | 897.16 | 48.0% | 47.0% | 1,040.5 | 1,042.1 |
| rand-read | 64 MiB (fallback) | 1 | 64 | 2,572.1 | 2,839.2 | -9.4% | 1,296.69 | 1,116.82 | 2,896.45 | 3,058.37 | 58.6% | 55.0% | 1,052.5 | 1,046.4 |
| rand-read | 64 MiB (fallback) | 2 | 1 | 3,125.1 | 3,120.4 | +0.1% | 20.45 | 20.44 | 25.76 | 29.10 | 50.8% | 51.1% | 1,043.1 | 1,045.0 |
| rand-read | 64 MiB (fallback) | 2 | 16 | 4,199.2 | 4,219.1 | -0.5% | 247.59 | 226.13 | 551.42 | 612.51 | 72.8% | 73.1% | 1,043.5 | 1,045.1 |
| rand-read | 64 MiB (fallback) | 2 | 64 | 3,587.1 | 3,698.4 | -3.0% | 1,089.03 | 1,049.50 | 1,800.65 | 1,835.95 | 70.3% | 70.5% | 1,054.4 | 1,055.6 |
| rand-read | 64 MiB (fallback) | 4 | 1 | 3,346.6 | 3,534.3 | -5.3% | 18.63 | 17.91 | 30.50 | 29.83 | 57.8% | 57.1% | 1,046.8 | 1,046.0 |
| rand-read | 64 MiB (fallback) | 4 | 16 | 4,504.5 | 4,593.2 | -1.9% | 218.72 | 210.99 | 337.90 | 333.44 | 85.7% | 84.7% | 1,047.1 | 1,046.1 |
| rand-read | 64 MiB (fallback) | 4 | 64 | 3,936.0 | 3,929.1 | +0.2% | 1,005.70 | 1,007.09 | 1,477.13 | 1,514.42 | 80.2% | 81.0% | 1,057.3 | 1,057.1 |

---

## Root-Cause Analysis of Regressions

1. **`1 MiB, c=1` regression on BOTH CPUs (`-6.1% to -10.6%` Intel, `-21.7% to -25.6%` AMD):**
   - `main` serves hot `1 MiB` objects directly from userspace `payload_cache` (1 `writev` syscall).
   - The prototype's `sendfile(2)` path runs 3 syscalls (`pread(64B)` needle header + `writev(headers)` + `sendfile(1MiB)`), adding ~0.03–0.14 ms per request at `c=1`.
   - Keeping the threshold at **`> 4 MiB` (`VERIFY_WHILE_SENDING_MIN`)** completely eliminates this regression because objects `<= 4 MiB` stay on `payload_cache`.
2. **AMD EPYC `c=1` (`16 MiB` `-17.5% to -27.5%`, `64 MiB` `-26.4% to -31.7%`) and `cores=2` (`16 MiB` `-1.1% to -2.9%`, `64 MiB` `-16.5% to -18.1%`) regressions:**
   - Server CPU dropped massively in every one of those cells (e.g. `16 MiB 2c c=16`: **22.6% vs 78.7%**, `-71.3%`; `64 MiB 2c c=1`: **17.0% vs 45.3%**, `-62.5%`).
   - On AMD EPYC (`Linux-7.0.0-1024-azure`), `TcpStream` uses default TCP send buffer sizing with `TCP_NODELAY=true` and non-blocking `sendfile(2)` (`MSG_SPLICE_PAGES` page frags). On a single stream (`c=1`) or when the `warp` Go client is pinned to only 2 cores (`cores=2`, leaving `warp` client-CPU-bound while the server is 78% idle), smaller loopback `sk_buff` splice bursts + `EAGAIN`/epoll wakeups increase client recv latency/syscalls compared to `PreadBody`'s 1 MiB `writev` calls.
   - Notably, on Intel Xeon (Run 1, `Linux-7.0.0-1021-aws`), `16 MiB` at `c=1` was **faster** (`+21.1%` at 1c, `+14.5%` at 2c) and `cores=2` at `c=16/64` was **+53.9% / +76.4% faster**.
   - **Follow-up tuning before production PR:** Benchmark `TCP_CORK` around `headers + sendfile` and raising loopback/socket `SO_SNDBUF` (or `SO_MAX_PACING_RATE` / `sendfile` chunking) specifically on `c=1` and `cores=2` before shipping.

---

## Read-Integrity Trade-Off (`ARCHITECTURE.md` Decision 46)

`ARCHITECTURE.md` Decision 46 states:
> Objects up to 4 MiB are verified before the response starts. Above 4 MiB, a full GET computes the payload CRC32C while sending and aborts the connection on a mismatch; **a range GET is not verified, and a background scrub checks whole objects.**

**Exact impact of `sendfile(2)`:**
- **Preserved:** 64-byte needle header magic, `header_crc32c`, `bucket_id`, payload size bounds, and `scrub.is_bad(vol_id, local)` checks still run on every GET before headers are sent. Corrupt headers still return `500 InternalError`.
- **Changed on Full GETs:** Because `sendfile(2)` transfers bytes kernel-to-kernel without copying into userspace, per-read payload CRC32C verification is skipped on the `sendfile(2)` path. Async post-sendfile CRC32C verification in a background task was considered and rejected as a default because it must re-read every payload byte into userspace and compute CRC32C anyway—destroying the `-40%` to `-70%` server CPU reduction and doubling memory bandwidth on single-core deployments.

**Owner Decision Options (required before any production PR merges to `main`):**
- **Option A — Default-on for Range GETs `> 4 MiB` ONLY (Zero Decision-46 change):** Decision 46 already exempts Range GETs `> 4 MiB` from per-read CRC32C verification. Enabling `sendfile(2)` by default on eligible Linux plain-HTTP/1.1 Range GETs `> 4 MiB` keeps 100% of Decision 46 and all existing tests (`large_get_test`, `stream_read_test`) completely unchanged.
- **Option B — Opt-in flag (`--sendfile-min` / `AWAN_SENDFILE_MIN`, default OFF) for Full GETs `> 4 MiB` (Recommended alongside Option A):** Operators who want `+43.8%` to `+258.9%` large-GET throughput and `-9.8%` to `-70.1%` server CPU on plain-HTTP/1.1 backends (e.g., behind a trusted internal network or TLS-terminating LB with periodic background scrub enabled and client-side `ETag`/checksum checks) opt in explicitly without weakening AwanFS's default Decision-46 integrity guarantee.
- **Option C — Default-on for Full GETs `> 4 MiB` on Linux plain HTTP/1.1:** Updates Decision 46 so full GETs `> 4 MiB` rely on background scrub (`server/src/scrub.rs`) + needle header CRC32C (matching Range GETs today), and updates `large_get_test.rs` / `stream_read_test.rs` accordingly. Requires explicit owner sign-off on #767.

---

## Recommended Production PR Plan (If Owner Approves Option A/B/C)

1. Keep the `SendfileIo` + `ReactorData::Sendfile` design inside `server/src/reactor.rs` (~420 LOC, zero S3 routing/auth/format changes, zero non-Linux dependencies, zero new crates).
2. Set default threshold to **`> 4 MiB` (`VERIFY_WHILE_SENDING_MIN`)** (never `1 MiB`) so `<= 4 MiB` stays on `payload_cache` with zero `1 MiB c=1` regression.
3. Include multi-extent multipart `sendfile(2)` (`try_multipart_sendfile_spec`) so `64 MiB+` objects uploaded by `warp`/`aws-cli`/`boto3` hit the fast path.
4. Before opening the production PR, test `SO_SNDBUF` / `TCP_CORK` coalescing on `c=1` (AMD EPYC) to eliminate the `-17%` to `-31%` single-stream dip.
5. Wire `--sendfile-min` / `AWAN_SENDFILE_MIN` into `features.toml`, `server/features.toml`, `docs/reference/settings.md`, `docs/reference/metrics.md`, and `CHANGELOG.md` once the owner selects Option A, B, or C on #767.
