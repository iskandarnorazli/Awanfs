`gh workflow run bench-scaling.yml --ref exp/490-simd-md5 -f matrix=true -f runs=5 -f build_b_ref=main -f patterns="seq-write,rand-write" -f sizes="4KiB,1MiB" -f concurrencies="1,4,16,64"` (run `51821015552`, https://github.com/iskandarnorazli/Awanfs/actions/runs/51821015552, Build A = `8826c8b` on `exp/490-simd-md5`, Build B = `main` `a061e63` verified in both jobs `160207742226` and `160207742581`)

# Multi-buffer SIMD MD5 for PUT ETags — Phase-0 Experiment (`EXP-490`, `#490`)

Five-round alternating A/B comparison (`core-scaling-ubuntu-latest` and `core-scaling-windows-latest` artifacts from run `51821015552`) evaluating pure-Rust multi-buffer SIMD MD5 (`server/src/simd_md5.rs`: SSE2 4-lane, AVX2 8-lane, AVX-512VL 4/8-lane, AVX-512F 16-lane, NEON 4-lane, scalar fallback; zero new crate or C dependencies) with cooperative dynamic-lane Tokio batching on buffered `PutObject` ETags (`DEFAULT_MIN_BATCH_BYTES = 4096`, `DEFAULT_SLICE_BLOCKS = 512`), measured in default `group` durability mode with MinIO `warp` across `seq-write` and `rand-write`, `4 KiB` and `1 MiB`, `1/2/4` pinned cores, and concurrencies `1, 4, 16, 64` (48 A/B cells per OS, 96 total).

Note on the raw report's `Change` column: `core_scaling.py` reports `(B / A - 1) * 100%`, so a **negative** percentage in `Change` means Build A (`exp/490-simd-md5`) achieved **higher** `ops/s` than Build B (`main`), while a **positive** percentage means Build A was slower. In the summary analysis below, throughput deltas (`A vs B`), P99 deltas (`A vs B`), and CPU-per-op deltas (`(A_CPU / A_ops) / (B_CPU / B_ops) - 1`) are explicitly labeled with Build A relative to Build B (`+` = higher in A, `-` = lower in A).

## Executive Verdict: CONDITIONAL GO (do not merge as-is with `MIN_BATCH_BYTES = 4096`)

1. **Multi-lane SIMD MD5 decisively cuts server CPU on concurrent `1 MiB` PUTs on both OSes (`36/36` cells improved `CPU/op`):**
   - **Windows (`1 MiB, c >= 4`, 18 cells, where `main` has no `md5-asm`):** `CPU/op` dropped **`-10.0%` to `-39.8%`** (`18/18` cells lower; `-21.7%` to `-39.8%` across all `12/12` `c = 16, 64` cells). Raw server CPU fell **`-3.1` to `-18.9` pp** (`-6.1%` to `-38.7%` relative, `18/18` cells lower). Throughput (`A vs B`) moved **`-3.3%` to `+5.5%`** (`16/18` cells higher; disk-bound near `~200–260 MiB/s`; the 2 slower cells were `seq-write 2c c=64` `-1.2%` and `rand-write 1c c=16` `-3.3%`).
   - **Linux (`1 MiB, c >= 4`, 18 cells, where `main` already uses `md5-asm`):** `CPU/op` dropped **`-8.1%` to `-33.6%`** (`18/18` cells lower; `-20.2%` to `-33.6%` across all `12/12` `c = 16, 64` cells), matching the `~35–40%` Amdahl ceiling predicted in `measurements/2026-11-27-put-cpu-profile-after-471.md`. Raw server CPU fell **`-22.4` to `+6.2` pp** (`17/18` cells lower; the sole cell with higher raw CPU% was `rand-write 2c c=16` `41.7%` vs `35.5%`, where `ops/s` jumped `+65.8%` from `152` to `252` so `CPU/op` still dropped `-29.1%`). Throughput (`A vs B`) ranged **`-34.8%` to `+65.8%`** (`9/18` higher, `9/18` lower) due to Azure virtual-disk flush variance (even `c = 1` scalar-only swung `-21.1%` to `+53.9%`).
2. **Zero `c = 1` overhead confirmed (mechanism strictly off at `c = 1`):**
   - Across all `12/12` `c = 1` cells (Linux + Windows, `4 KiB` + `1 MiB`), `[simd-md5]` counters recorded **`0` SIMD jobs and `0` SIMD batches** (`100%` scalar fast path).
   - On Windows (low-jitter disk), `c = 1` stayed within noise: `4 KiB` `ops/s` **`-2.4%` to `+4.0%`** (`P99` **`-11.4%` to `+9.2%`**), `1 MiB` `ops/s` **`-1.6%` to `+2.8%`** (`P99` **`-12.9%` to `+5.3%`**). On Linux, `c = 1` `CPU/op` stayed flat (`4 KiB`: **`-1.6%` to `+3.9%`**; `1 MiB`: **`-6.2%` to `+6.9%`**), while `ops/s` and `P99` reflected virtual-disk flush variance (`4 KiB` `ops/s` `+4.7%` to `+67.2%`, `P99` `-76.7%` to `+12.8%`; `1 MiB` `ops/s` `-21.1%` to `+53.9%`, `P99` `-84.8%` to `+372.6%`).
3. **Why NOT merge as-is — two concrete regressions to address before any production PR:**
   - **Regression A (`4 KiB, c >= 4`):** Setting `DEFAULT_MIN_BATCH_BYTES = 4096` caused batching overhead (`Mutex` + `oneshot` + `yield_now()` + cross-core cache-line migration) to exceed `4 KiB` scalar MD5 time (`~6–9 us`). In addition, the `8826c8b` prototype kept `_put_hash_guard` (`PutInflightGuard`) alive across `lock_key` and `store_object` (`server/src/ops/object.rs:2903`) so 1-core Tokio could still observe concurrent PUTs whose bodies arrived in a single socket read; that caused disk-waiting PUTs to keep `inflight_puts > 1`, triggering `yield_now()` even when only one `4 KiB` PUT was actively hashing. On **Windows `4 KiB, c >= 4`**, `ops/s` regressed on **`11/18` cells** (`-7.7%` to `+9.7%`; worst: `seq-write 4c c=16` `-7.7%`, `seq-write 1c c=64` `-7.6%`, `rand-write 4c c=16` `-5.9%`), `CPU/op` increased on **`12/18` cells** (`-10.9%` to `+15.5%`), and `P99` rose at `1c c=64` (`+43.0%` seq-write, `+48.7%` rand-write) and `4c c=16` (`+21.5%` seq-write, `+10.1%` rand-write). On **Linux `4 KiB, c >= 4`**, `CPU/op` increased on **`13/18` cells** (`-10.3%` to `+17.0%`) and `ops/s` was lower on `4/18` cells: severely at `1c c=64` on both patterns (`seq-write 1c c=64`: `-31.6%` ops/s, `P99` `111.39` vs `28.06 ms` `+297.0%`, `CPU/op` `+17.0%`; `rand-write 1c c=64`: `-11.2%` ops/s, `P99` `58.03` vs `23.35 ms` `+148.5%`, `CPU/op` `+4.7%`), plus sub-1% noise at `rand-write 4c c=4` (`-0.4%`) and `rand-write 2c c=64` (`-0.1%`).
   - **Regression B (`1 MiB, c = 64` tail P99 on Windows + disk-bound ceiling):** On **Windows `1 MiB, c = 64`**, all `6/6` cells showed higher P99 (`+4.6%` to `+22.6%`: `seq-write` `1c` `+15.9%`, `2c` `+22.6%`, `4c` `+4.6%`; `rand-write` `1c` `+22.5%`, `2c` `+10.7%`, `4c` `+12.6%`) because 16-lane SIMD waves release 16 × 1 MiB completions simultaneously into the disk group-commit queue, and `rand-write 2c c=4` rose `+11.0%` (`28.52` vs `25.69 ms`). On **Linux `1 MiB, c >= 4`**, P99 regressed >10% on `rand-write 4c c=4` (`+387.1%`), `rand-write 2c c=4` (`+167.6%`), `rand-write 1c c=16` (`+48.5%`), and `seq-write 1c c=16` (`+11.0%`), and `ops/s` was lower on `9/18` cells (`seq-write 1c c=16` `-4.7%`, `1c c=64` `-3.8%`, `2c c=16` `-11.6%`, `4c c=64` `-3.1%`; `rand-write 1c c=16` `-22.1%`, `1c c=64` `-11.2%`, `2c c=4` `-2.7%`, `4c c=4` `-16.3%`, `4c c=16` `-34.8%`). On single-disk hosted runners (`~250 MiB/s` disk cap), CPU savings do not yet translate into proportional `ops/s` gains until storage is faster (multi-disk JBOD / NVMe, `#27`).
4. **Recommended next step before opening a merge PR:**
   - Raise `DEFAULT_MIN_BATCH_BYTES` from `4096` to `65536` (`64 KiB`) so `4 KiB` PUTs take the zero-overhead scalar fast path with zero regression.
   - Drop `_put_hash_guard` (`PutInflightGuard`) immediately after `hash_bytes(&decoded_bytes).await` (before `lock_key` / `store_object`) so disk-waiting requests never inflate `inflight_puts` or trigger unnecessary `yield_now()` calls.
   - Evaluate capping batch width at `8` lanes (`AVX-512VL8` / `AVX2`) vs `16` lanes (`AVX-512F16`) to check whether smaller waves eliminate the `+4.6%` to `+22.6%` `c = 64` P99 wave tail on Windows while keeping the `-20%` to `-40%` `1 MiB` CPU reduction.
   - Add a `cargo fuzz` differential target in `server/fuzz/` pinning SIMD MD5 against `md-5`, and re-benchmark on a CPU-bound / fast-NVMe or multi-disk runner.

## Architecture & Format Impact

- **`FORMAT.md` / Stored bytes:** Unchanged. Every needle header, ETag (`etag_hi`, `etag_lo`), journal record, and bucket manifest byte is bit-exact RFC 1321 MD5 matching `md-5` (`server/tests/simd_md5_test.rs`).
- **`ARCHITECTURE.md`:** Zero Decisions changed. Pure-Rust CPU SIMD (`SSE2`/`AVX2`/`AVX-512VL`/`AVX-512F`/`NEON`) with zero C/GPU/APU dependencies aligns with **Decision 66** (prefer CPU vector instructions; no GPU/APU offload; single-disk sync remains the throughput ceiling on hosted single-disk runners).

---

## Local Microbenchmark (Single-Core Kernel Speedup vs `md-5` with `md5-asm`)

Command: `CARGO_INCREMENTAL=0 cargo test --locked --release --manifest-path server/Cargo.toml --test simd_md5_test bench_simd_md5_backends_and_batcher -- --ignored --nocapture` (4-vCPU Intel Xeon @ 2.00 GHz, Skylake-SP with `sse2`, `avx2`, `avx512f`, `avx512vl`).

| Size | `md-5` (`md5-asm`, 1L) | `scalar` (1L) | `sse2` (4L) | `avx512vl4` (4L) | `avx2` (8L) | `avx512vl8` (8L) | `avx512f16` (16L) |
|---|---|---|---|---|---|---|---|
| 4 KiB (`125.0 MiB`) | 181.3 MiB/s (`1.00x`) | 153.0 MiB/s (`0.84x`) | 549.6 MiB/s (`3.03x`) | 768.0 MiB/s (`4.24x`) | 1,197.5 MiB/s (`6.61x`) | 1,662.5 MiB/s (`9.17x`) | 2,029.1 MiB/s (`11.19x`) |
| 1 MiB (`320.0 MiB`) | 146.4 MiB/s (`1.00x`) | 154.7 MiB/s (`1.06x`) | 429.5 MiB/s (`2.93x`) | 657.8 MiB/s (`4.49x`) | 1,345.3 MiB/s (`9.19x`) | 1,572.3 MiB/s (`10.74x`) | 1,827.0 MiB/s (`12.48x`) |

---

## Ubuntu (`ubuntu-latest`) — Build A (`exp/490-simd-md5` `8826c8b`) vs Build B (`main` `a061e63`)

- **Machine:** runnervmee2he (Linux-7.0.0-1024-azure-x86_64-with-glibc2.43, 4 logical cores, 15.6 GB RAM, CPU: AMD EPYC 9V74 80-Core Processor)

Build A (`--server-bin`) sha256 `85fa5e3b1927`; build B (`--server-bin-b`) sha256 `1f275d8137e7`. Both ran alternately at every core count, on this machine.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 1,278 | 1,012 | -20.8% | 2.13 | 3.64 | 12.3% | 9.4% |
| seq-write | 4 KiB | 1 | 4 | 2,218 | 1,640 | -26.1% | 4.47 | 32.34 | 17.7% | 13.3% |
| seq-write | 4 KiB | 1 | 16 | 4,239 | 2,897 | -31.7% | 16.20 | 80.61 | 25.8% | 19.1% |
| seq-write | 4 KiB | 1 | 64 | 4,235 | 6,187 | +46.1% | 111.39 | 28.06 | 29.3% | 36.6% |
| seq-write | 4 KiB | 2 | 1 | 1,356 | 983 | -27.5% | 2.33 | 3.00 | 14.4% | 10.2% |
| seq-write | 4 KiB | 2 | 4 | 3,060 | 2,834 | -7.4% | 3.89 | 4.63 | 29.4% | 26.1% |
| seq-write | 4 KiB | 2 | 16 | 6,931 | 5,730 | -17.3% | 10.02 | 12.32 | 47.4% | 39.4% |
| seq-write | 4 KiB | 2 | 64 | 9,801 | 9,457 | -3.5% | 18.27 | 33.10 | 61.6% | 55.4% |
| seq-write | 4 KiB | 4 | 1 | 1,374 | 822 | -40.2% | 1.97 | 8.46 | 14.8% | 9.0% |
| seq-write | 4 KiB | 4 | 4 | 3,498 | 1,988 | -43.2% | 3.09 | 12.66 | 36.3% | 19.9% |
| seq-write | 4 KiB | 4 | 16 | 6,712 | 4,674 | -30.4% | 6.44 | 28.98 | 47.8% | 32.9% |
| seq-write | 4 KiB | 4 | 64 | 9,600 | 6,978 | -27.3% | 18.03 | 76.21 | 59.3% | 42.6% |
| seq-write | 1 MiB | 1 | 1 | 86 | 109 | +26.9% | 241.10 | 51.02 | 15.6% | 18.5% |
| seq-write | 1 MiB | 1 | 4 | 138 | 120 | -12.7% | 204.25 | 318.64 | 20.9% | 22.0% |
| seq-write | 1 MiB | 1 | 16 | 161 | 169 | +5.5% | 173.38 | 156.13 | 21.0% | 32.0% |
| seq-write | 1 MiB | 1 | 64 | 175 | 182 | +3.9% | 678.83 | 657.12 | 23.1% | 36.2% |
| seq-write | 1 MiB | 2 | 1 | 116 | 89 | -22.8% | 131.16 | 159.93 | 22.2% | 17.7% |
| seq-write | 1 MiB | 2 | 4 | 211 | 195 | -7.4% | 136.50 | 197.98 | 38.2% | 42.7% |
| seq-write | 1 MiB | 2 | 16 | 214 | 242 | +13.0% | 131.02 | 135.55 | 36.1% | 52.9% |
| seq-write | 1 MiB | 2 | 64 | 252 | 231 | -8.3% | 523.66 | 583.86 | 42.2% | 52.4% |
| seq-write | 1 MiB | 4 | 1 | 152 | 131 | -14.2% | 13.07 | 34.01 | 29.4% | 25.7% |
| seq-write | 1 MiB | 4 | 4 | 252 | 240 | -4.6% | 34.15 | 47.16 | 46.0% | 51.1% |
| seq-write | 1 MiB | 4 | 16 | 252 | 223 | -11.5% | 113.51 | 182.19 | 45.9% | 52.6% |
| seq-write | 1 MiB | 4 | 64 | 247 | 255 | +3.0% | 497.91 | 471.97 | 45.6% | 60.8% |
| rand-write | 4 KiB | 1 | 1 | 1,252 | 1,090 | -13.0% | 1.71 | 2.33 | 11.7% | 9.8% |
| rand-write | 4 KiB | 1 | 4 | 2,860 | 2,640 | -7.7% | 3.46 | 4.28 | 21.4% | 19.5% |
| rand-write | 4 KiB | 1 | 16 | 5,673 | 5,500 | -3.1% | 6.91 | 7.12 | 30.9% | 33.4% |
| rand-write | 4 KiB | 1 | 64 | 5,604 | 6,314 | +12.7% | 58.03 | 23.35 | 34.2% | 36.8% |
| rand-write | 4 KiB | 2 | 1 | 1,307 | 1,248 | -4.5% | 2.68 | 2.93 | 13.6% | 12.7% |
| rand-write | 4 KiB | 2 | 4 | 3,130 | 2,956 | -5.5% | 4.81 | 3.94 | 28.2% | 25.7% |
| rand-write | 4 KiB | 2 | 16 | 6,458 | 6,004 | -7.0% | 11.19 | 14.73 | 43.0% | 38.0% |
| rand-write | 4 KiB | 2 | 64 | 9,431 | 9,440 | +0.1% | 21.59 | 20.74 | 57.2% | 54.6% |
| rand-write | 4 KiB | 4 | 1 | 1,024 | 950 | -7.2% | 2.21 | 1.96 | 11.1% | 10.1% |
| rand-write | 4 KiB | 4 | 4 | 3,288 | 3,302 | +0.4% | 3.18 | 3.33 | 32.9% | 31.6% |
| rand-write | 4 KiB | 4 | 16 | 6,784 | 6,477 | -4.5% | 6.67 | 8.20 | 47.3% | 44.0% |
| rand-write | 4 KiB | 4 | 64 | 9,824 | 9,548 | -2.8% | 17.15 | 21.16 | 58.4% | 57.0% |
| rand-write | 1 MiB | 1 | 1 | 98 | 114 | +15.9% | 92.26 | 26.45 | 16.2% | 20.1% |
| rand-write | 1 MiB | 1 | 4 | 172 | 167 | -3.1% | 33.85 | 58.82 | 25.7% | 30.2% |
| rand-write | 1 MiB | 1 | 16 | 134 | 172 | +28.5% | 239.83 | 161.52 | 17.8% | 32.6% |
| rand-write | 1 MiB | 1 | 64 | 167 | 188 | +12.8% | 741.17 | 676.35 | 22.9% | 37.7% |
| rand-write | 1 MiB | 2 | 1 | 157 | 102 | -34.7% | 14.68 | 96.62 | 30.6% | 19.5% |
| rand-write | 1 MiB | 2 | 4 | 214 | 220 | +2.4% | 168.48 | 62.96 | 41.9% | 49.1% |
| rand-write | 1 MiB | 2 | 16 | 252 | 152 | -39.6% | 113.30 | 244.09 | 41.7% | 35.5% |
| rand-write | 1 MiB | 2 | 64 | 253 | 177 | -30.0% | 537.00 | 749.17 | 41.8% | 42.4% |
| rand-write | 1 MiB | 4 | 1 | 136 | 154 | +13.4% | 43.22 | 16.87 | 26.3% | 30.0% |
| rand-write | 1 MiB | 4 | 4 | 205 | 245 | +19.8% | 154.18 | 31.65 | 39.0% | 50.7% |
| rand-write | 1 MiB | 4 | 16 | 135 | 207 | +53.7% | 269.07 | 269.16 | 24.3% | 46.7% |
| rand-write | 1 MiB | 4 | 64 | 251 | 250 | -0.5% | 563.37 | 531.08 | 45.6% | 60.0% |

---

## Windows (`windows-latest`) — Build A (`exp/490-simd-md5` `8826c8b`) vs Build B (`main` `a061e63`)

- **Machine:** runnervm8z2it (Windows-2025Server-10.0.26100-SP0, 4 logical cores, 16.0 GB RAM, CPU: AMD64 Family 25 Model 17 Stepping 1, AuthenticAMD)

Build A (`--server-bin`) sha256 `48de925a434a`; build B (`--server-bin-b`) sha256 `b613ebd517a4`. Both ran alternately at every core count, on this machine.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 1,826 | 1,867 | +2.3% | 1.43 | 1.31 | 21.8% | 24.1% |
| seq-write | 4 KiB | 1 | 4 | 4,201 | 4,298 | +2.3% | 2.46 | 2.33 | 32.1% | 32.4% |
| seq-write | 4 KiB | 1 | 16 | 5,086 | 5,296 | +4.1% | 9.06 | 7.96 | 36.5% | 34.7% |
| seq-write | 4 KiB | 1 | 64 | 2,829 | 3,061 | +8.2% | 52.53 | 36.73 | 33.5% | 35.9% |
| seq-write | 4 KiB | 2 | 1 | 1,597 | 1,536 | -3.9% | 1.79 | 2.02 | 28.0% | 26.1% |
| seq-write | 4 KiB | 2 | 4 | 3,806 | 3,885 | +2.1% | 3.05 | 3.14 | 49.2% | 48.8% |
| seq-write | 4 KiB | 2 | 16 | 6,853 | 6,652 | -2.9% | 6.22 | 6.25 | 64.2% | 62.0% |
| seq-write | 4 KiB | 2 | 64 | 8,209 | 7,485 | -8.8% | 20.38 | 20.65 | 67.6% | 67.3% |
| seq-write | 4 KiB | 4 | 1 | 1,492 | 1,490 | -0.2% | 1.17 | 1.22 | 24.9% | 24.6% |
| seq-write | 4 KiB | 4 | 4 | 3,538 | 3,634 | +2.7% | 2.50 | 2.47 | 64.7% | 58.6% |
| seq-write | 4 KiB | 4 | 16 | 4,975 | 5,391 | +8.4% | 12.64 | 10.40 | 78.8% | 73.9% |
| seq-write | 4 KiB | 4 | 64 | 6,783 | 6,669 | -1.7% | 29.42 | 31.67 | 75.3% | 76.1% |
| seq-write | 1 MiB | 1 | 1 | 192 | 191 | -0.7% | 6.09 | 6.99 | 30.2% | 32.0% |
| seq-write | 1 MiB | 1 | 4 | 204 | 195 | -4.4% | 41.44 | 43.59 | 25.2% | 32.1% |
| seq-write | 1 MiB | 1 | 16 | 211 | 209 | -0.9% | 134.61 | 149.06 | 23.6% | 36.0% |
| seq-write | 1 MiB | 1 | 64 | 220 | 216 | -1.8% | 470.10 | 405.64 | 23.9% | 39.0% |
| seq-write | 1 MiB | 2 | 1 | 193 | 194 | +0.6% | 6.66 | 6.88 | 34.7% | 33.4% |
| seq-write | 1 MiB | 2 | 4 | 255 | 242 | -5.2% | 27.11 | 29.24 | 38.0% | 44.0% |
| seq-write | 1 MiB | 2 | 16 | 223 | 221 | -0.9% | 108.23 | 127.44 | 29.8% | 42.0% |
| seq-write | 1 MiB | 2 | 64 | 246 | 249 | +1.4% | 514.83 | 419.98 | 31.0% | 47.0% |
| seq-write | 1 MiB | 4 | 1 | 186 | 181 | -2.5% | 6.93 | 6.93 | 33.5% | 33.8% |
| seq-write | 1 MiB | 4 | 4 | 260 | 249 | -4.2% | 27.98 | 27.34 | 48.0% | 51.1% |
| seq-write | 1 MiB | 4 | 16 | 249 | 245 | -1.6% | 121.71 | 113.07 | 37.1% | 48.9% |
| seq-write | 1 MiB | 4 | 64 | 250 | 246 | -1.8% | 455.48 | 435.36 | 34.9% | 48.0% |
| rand-write | 4 KiB | 1 | 1 | 1,888 | 1,883 | -0.2% | 1.31 | 1.41 | 23.1% | 23.5% |
| rand-write | 4 KiB | 1 | 4 | 4,236 | 4,358 | +2.9% | 2.29 | 2.32 | 31.2% | 31.7% |
| rand-write | 4 KiB | 1 | 16 | 5,986 | 5,873 | -1.9% | 5.94 | 6.01 | 34.6% | 34.0% |
| rand-write | 4 KiB | 1 | 64 | 2,788 | 2,857 | +2.5% | 53.77 | 36.16 | 36.3% | 35.7% |
| rand-write | 4 KiB | 2 | 1 | 1,612 | 1,652 | +2.4% | 1.61 | 1.56 | 26.4% | 24.2% |
| rand-write | 4 KiB | 2 | 4 | 3,863 | 3,909 | +1.2% | 3.00 | 2.99 | 49.0% | 51.9% |
| rand-write | 4 KiB | 2 | 16 | 6,867 | 6,688 | -2.6% | 6.21 | 6.05 | 61.7% | 62.8% |
| rand-write | 4 KiB | 2 | 64 | 8,121 | 7,452 | -8.2% | 20.09 | 21.15 | 65.9% | 67.9% |
| rand-write | 4 KiB | 4 | 1 | 1,516 | 1,510 | -0.4% | 1.17 | 1.18 | 24.9% | 24.3% |
| rand-write | 4 KiB | 4 | 4 | 3,536 | 3,614 | +2.2% | 2.52 | 2.58 | 60.8% | 61.6% |
| rand-write | 4 KiB | 4 | 16 | 4,989 | 5,304 | +6.3% | 12.88 | 11.70 | 74.2% | 74.5% |
| rand-write | 4 KiB | 4 | 64 | 6,943 | 6,800 | -2.1% | 26.94 | 29.61 | 77.0% | 75.0% |
| rand-write | 1 MiB | 1 | 1 | 190 | 190 | -0.0% | 6.29 | 6.25 | 31.4% | 31.0% |
| rand-write | 1 MiB | 1 | 4 | 210 | 202 | -3.7% | 45.95 | 45.66 | 25.9% | 33.5% |
| rand-write | 1 MiB | 1 | 16 | 208 | 215 | +3.4% | 127.32 | 140.28 | 22.9% | 36.5% |
| rand-write | 1 MiB | 1 | 64 | 223 | 216 | -3.0% | 477.61 | 389.96 | 25.0% | 38.9% |
| rand-write | 1 MiB | 2 | 1 | 194 | 195 | +0.5% | 6.53 | 6.40 | 34.4% | 35.3% |
| rand-write | 1 MiB | 2 | 4 | 250 | 237 | -5.1% | 28.52 | 25.69 | 38.8% | 43.5% |
| rand-write | 1 MiB | 2 | 16 | 224 | 216 | -3.4% | 112.38 | 134.63 | 29.4% | 40.1% |
| rand-write | 1 MiB | 2 | 64 | 246 | 245 | -0.6% | 472.47 | 426.78 | 30.5% | 49.4% |
| rand-write | 1 MiB | 4 | 1 | 185 | 188 | +1.6% | 6.98 | 6.63 | 33.5% | 34.1% |
| rand-write | 1 MiB | 4 | 4 | 257 | 254 | -1.1% | 28.34 | 28.96 | 46.7% | 53.3% |
| rand-write | 1 MiB | 4 | 16 | 248 | 246 | -1.0% | 118.00 | 114.92 | 38.6% | 48.9% |
| rand-write | 1 MiB | 4 | 64 | 251 | 245 | -2.2% | 480.96 | 427.30 | 34.9% | 48.2% |

---

## Mechanism Verification: Per-Cell `[simd-md5]` Counters (Aggregated Across All 5 Runs of Build A)

Both hosted runners (`ubuntu-latest` job `160207742226` and `windows-latest` job `160207742581`) detected `max_lanes = 16` (`AVX-512F` + `AVX-512VL`). Every `c = 1` cell recorded `0` SIMD jobs and `0` SIMD batches (`100%` scalar fast path). Every concurrent `1 MiB` cell (`c >= 4`) hashed `78.4%–99.9%` (Linux) and `86.7%–100.0%` (Windows) of PUTs via multi-lane SIMD, reaching `9.10–15.27` average active lanes per batch at `c = 64`.

### Ubuntu (`ubuntu-latest`, job `160207742226`)

| Pattern | Size | Cores | Concurrency | Max Lanes | SIMD Jobs (% of total) | Scalar Jobs | SIMD Batches | 4L / 8L / 16L Batches | Avg Lanes/Batch |
|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 16 | 0 (0.0%) | 11,486 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 4 KiB | 1 | 4 | 16 | 7,089 (35.9%) | 12,672 | 3,407 | 3,407 / 0 / 0 | 2.08 |
| seq-write | 4 KiB | 1 | 16 | 16 | 37,741 (93.3%) | 2,714 | 7,271 | 3,825 / 2,297 / 1,149 | 5.19 |
| seq-write | 4 KiB | 1 | 64 | 16 | 47,024 (99.5%) | 230 | 4,164 | 757 / 637 / 2,770 | 11.29 |
| seq-write | 4 KiB | 2 | 1 | 16 | 0 (0.0%) | 11,832 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 4 KiB | 2 | 4 | 16 | 5,202 (17.3%) | 24,785 | 2,600 | 2,600 / 0 / 0 | 2.00 |
| seq-write | 4 KiB | 2 | 16 | 16 | 12,012 (18.3%) | 53,780 | 5,398 | 5,336 / 60 / 2 | 2.23 |
| seq-write | 4 KiB | 2 | 64 | 16 | 67,293 (69.5%) | 29,564 | 11,907 | 6,884 / 2,417 / 2,606 | 5.65 |
| seq-write | 4 KiB | 4 | 1 | 16 | 0 (0.0%) | 11,829 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 4 KiB | 4 | 4 | 16 | 7,480 (22.0%) | 26,590 | 3,652 | 3,652 / 0 / 0 | 2.05 |
| seq-write | 4 KiB | 4 | 16 | 16 | 32,077 (50.5%) | 31,501 | 10,504 | 8,994 / 1,286 / 224 | 3.05 |
| seq-write | 4 KiB | 4 | 64 | 16 | 74,211 (80.2%) | 18,268 | 12,394 | 6,794 / 2,582 / 3,018 | 5.99 |
| seq-write | 1 MiB | 1 | 1 | 16 | 0 (0.0%) | 788 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 1 MiB | 1 | 4 | 16 | 1,390 (98.2%) | 25 | 21,005 | 21,005 / 0 / 0 | 2.04 |
| seq-write | 1 MiB | 1 | 16 | 16 | 1,512 (99.2%) | 12 | 5,899 | 417 / 3,702 / 1,780 | 7.94 |
| seq-write | 1 MiB | 1 | 64 | 16 | 1,920 (99.7%) | 6 | 2,769 | 129 / 386 / 2,254 | 12.52 |
| seq-write | 1 MiB | 2 | 1 | 16 | 0 (0.0%) | 1,151 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 1 MiB | 2 | 4 | 16 | 1,739 (89.4%) | 207 | 24,343 | 24,343 / 0 / 0 | 2.07 |
| seq-write | 1 MiB | 2 | 16 | 16 | 2,107 (99.7%) | 6 | 8,759 | 1,191 / 4,839 / 2,729 | 7.32 |
| seq-write | 1 MiB | 2 | 64 | 16 | 2,671 (99.8%) | 6 | 3,923 | 520 / 645 / 2,758 | 11.09 |
| seq-write | 1 MiB | 4 | 1 | 16 | 0 (0.0%) | 1,468 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 1 MiB | 4 | 4 | 16 | 1,905 (79.5%) | 492 | 26,212 | 26,212 / 0 / 0 | 2.08 |
| seq-write | 1 MiB | 4 | 16 | 16 | 2,395 (99.3%) | 17 | 11,558 | 2,832 / 6,461 / 2,265 | 6.48 |
| seq-write | 1 MiB | 4 | 64 | 16 | 2,619 (99.9%) | 2 | 3,751 | 563 / 726 / 2,462 | 10.77 |
| rand-write | 4 KiB | 1 | 1 | 16 | 0 (0.0%) | 10,995 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 4 KiB | 1 | 4 | 16 | 12,340 (45.9%) | 14,549 | 6,027 | 6,027 / 0 / 0 | 2.05 |
| rand-write | 4 KiB | 1 | 16 | 16 | 51,057 (92.5%) | 4,156 | 10,164 | 5,539 / 3,159 / 1,466 | 5.02 |
| rand-write | 4 KiB | 1 | 64 | 16 | 56,586 (99.5%) | 266 | 4,955 | 810 / 790 / 3,355 | 11.42 |
| rand-write | 4 KiB | 2 | 1 | 16 | 0 (0.0%) | 12,623 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 4 KiB | 2 | 4 | 16 | 6,019 (19.8%) | 24,311 | 3,006 | 3,006 / 0 / 0 | 2.00 |
| rand-write | 4 KiB | 2 | 16 | 16 | 12,154 (20.7%) | 46,443 | 5,379 | 5,297 / 80 / 2 | 2.26 |
| rand-write | 4 KiB | 2 | 64 | 16 | 55,811 (69.0%) | 25,120 | 9,959 | 5,738 / 2,111 / 2,110 | 5.60 |
| rand-write | 4 KiB | 4 | 1 | 16 | 0 (0.0%) | 10,786 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 4 KiB | 4 | 4 | 16 | 6,493 (21.6%) | 23,600 | 3,151 | 3,151 / 0 / 0 | 2.06 |
| rand-write | 4 KiB | 4 | 16 | 16 | 32,943 (50.8%) | 31,933 | 10,903 | 9,412 / 1,268 / 223 | 3.02 |
| rand-write | 4 KiB | 4 | 64 | 16 | 76,759 (80.1%) | 19,096 | 12,924 | 7,178 / 2,662 / 3,084 | 5.94 |
| rand-write | 1 MiB | 1 | 1 | 16 | 0 (0.0%) | 917 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 1 MiB | 1 | 4 | 16 | 1,545 (99.0%) | 15 | 23,596 | 23,596 / 0 / 0 | 2.02 |
| rand-write | 1 MiB | 1 | 16 | 16 | 1,230 (98.6%) | 17 | 4,366 | 587 / 2,359 / 1,420 | 8.02 |
| rand-write | 1 MiB | 1 | 64 | 16 | 1,861 (99.8%) | 3 | 2,593 | 305 / 304 / 1,984 | 11.90 |
| rand-write | 1 MiB | 2 | 1 | 16 | 0 (0.0%) | 1,483 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 1 MiB | 2 | 4 | 16 | 1,737 (81.2%) | 401 | 23,552 | 23,552 / 0 / 0 | 2.11 |
| rand-write | 1 MiB | 2 | 16 | 16 | 2,552 (99.8%) | 6 | 11,245 | 928 / 7,623 / 2,694 | 7.32 |
| rand-write | 1 MiB | 2 | 64 | 16 | 2,399 (99.8%) | 5 | 3,510 | 484 / 694 / 2,332 | 11.17 |
| rand-write | 1 MiB | 4 | 1 | 16 | 0 (0.0%) | 1,205 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 1 MiB | 4 | 4 | 16 | 1,545 (78.4%) | 425 | 20,872 | 20,872 / 0 / 0 | 2.08 |
| rand-write | 1 MiB | 4 | 16 | 16 | 1,699 (99.1%) | 15 | 7,936 | 2,048 / 3,720 / 2,168 | 6.73 |
| rand-write | 1 MiB | 4 | 64 | 16 | 2,437 (99.8%) | 4 | 3,478 | 802 / 782 / 1,894 | 9.91 |

### Windows (`windows-latest`, job `160207742581`)

| Pattern | Size | Cores | Concurrency | Max Lanes | SIMD Jobs (% of total) | Scalar Jobs | SIMD Batches | 4L / 8L / 16L Batches | Avg Lanes/Batch |
|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 16 | 0 (0.0%) | 18,220 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 4 KiB | 1 | 4 | 16 | 25,378 (60.1%) | 16,876 | 11,213 | 11,213 / 0 / 0 | 2.26 |
| seq-write | 4 KiB | 1 | 16 | 16 | 41,338 (81.2%) | 9,549 | 11,420 | 9,366 / 1,254 / 800 | 3.62 |
| seq-write | 4 KiB | 1 | 64 | 16 | 28,763 (98.3%) | 487 | 2,610 | 536 / 402 / 1,672 | 11.02 |
| seq-write | 4 KiB | 2 | 1 | 16 | 0 (0.0%) | 15,974 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 4 KiB | 2 | 4 | 16 | 5,652 (14.8%) | 32,448 | 2,790 | 2,790 / 0 / 0 | 2.03 |
| seq-write | 4 KiB | 2 | 16 | 16 | 39,880 (58.4%) | 28,423 | 11,063 | 8,236 / 2,465 / 362 | 3.61 |
| seq-write | 4 KiB | 2 | 64 | 16 | 71,410 (87.7%) | 9,983 | 8,631 | 3,260 / 1,668 / 3,703 | 8.27 |
| seq-write | 4 KiB | 4 | 1 | 16 | 0 (0.0%) | 14,976 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 4 KiB | 4 | 4 | 16 | 1,540 (4.4%) | 33,635 | 765 | 765 / 0 / 0 | 2.01 |
| seq-write | 4 KiB | 4 | 16 | 16 | 6,683 (13.4%) | 43,266 | 2,487 | 2,258 / 186 / 43 | 2.69 |
| seq-write | 4 KiB | 4 | 64 | 16 | 60,382 (88.4%) | 7,893 | 5,557 | 1,269 / 765 / 3,523 | 10.87 |
| seq-write | 1 MiB | 1 | 1 | 16 | 0 (0.0%) | 1,926 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 1 MiB | 1 | 4 | 16 | 1,886 (91.8%) | 169 | 21,818 | 21,818 / 0 / 0 | 2.75 |
| seq-write | 1 MiB | 1 | 16 | 16 | 2,104 (99.3%) | 14 | 5,761 | 1,283 / 1,054 / 3,424 | 9.81 |
| seq-write | 1 MiB | 1 | 64 | 16 | 2,424 (100.0%) | 1 | 3,078 | 192 / 166 / 2,720 | 14.41 |
| seq-write | 1 MiB | 2 | 1 | 16 | 0 (0.0%) | 1,915 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 1 MiB | 2 | 4 | 16 | 2,277 (89.1%) | 278 | 23,617 | 23,617 / 0 / 0 | 2.84 |
| seq-write | 1 MiB | 2 | 16 | 16 | 2,252 (98.9%) | 25 | 8,654 | 3,124 / 1,909 / 3,621 | 7.78 |
| seq-write | 1 MiB | 2 | 64 | 16 | 2,714 (99.8%) | 5 | 4,132 | 875 / 403 / 2,854 | 11.61 |
| seq-write | 1 MiB | 4 | 1 | 16 | 0 (0.0%) | 1,850 | 0 | 0 / 0 / 0 | 0.00 |
| seq-write | 1 MiB | 4 | 4 | 16 | 2,248 (86.7%) | 344 | 24,876 | 24,876 / 0 / 0 | 2.50 |
| seq-write | 1 MiB | 4 | 16 | 16 | 2,516 (99.1%) | 24 | 17,411 | 10,316 / 4,451 / 2,644 | 4.90 |
| seq-write | 1 MiB | 4 | 64 | 16 | 2,712 (99.4%) | 16 | 5,846 | 2,032 / 872 / 2,942 | 9.10 |
| rand-write | 4 KiB | 1 | 1 | 16 | 0 (0.0%) | 18,838 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 4 KiB | 1 | 4 | 16 | 24,272 (58.6%) | 17,141 | 10,829 | 10,829 / 0 / 0 | 2.24 |
| rand-write | 4 KiB | 1 | 16 | 16 | 44,604 (76.4%) | 13,775 | 14,487 | 12,846 / 1,250 / 391 | 3.08 |
| rand-write | 4 KiB | 1 | 64 | 16 | 27,589 (97.6%) | 672 | 2,647 | 697 / 358 / 1,592 | 10.43 |
| rand-write | 4 KiB | 2 | 1 | 16 | 0 (0.0%) | 16,212 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 4 KiB | 2 | 4 | 16 | 5,284 (13.7%) | 33,327 | 2,615 | 2,615 / 0 / 0 | 2.02 |
| rand-write | 4 KiB | 2 | 16 | 16 | 40,963 (59.9%) | 27,451 | 11,292 | 8,343 / 2,553 / 396 | 3.63 |
| rand-write | 4 KiB | 2 | 64 | 16 | 72,030 (89.1%) | 8,813 | 8,602 | 3,161 / 1,699 / 3,742 | 8.38 |
| rand-write | 4 KiB | 4 | 1 | 16 | 0 (0.0%) | 15,148 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 4 KiB | 4 | 4 | 16 | 1,465 (4.1%) | 34,166 | 729 | 729 / 0 / 0 | 2.01 |
| rand-write | 4 KiB | 4 | 16 | 16 | 7,819 (15.6%) | 42,357 | 2,852 | 2,587 / 204 / 61 | 2.74 |
| rand-write | 4 KiB | 4 | 64 | 16 | 63,400 (91.7%) | 5,757 | 5,696 | 1,141 / 842 / 3,713 | 11.13 |
| rand-write | 1 MiB | 1 | 1 | 16 | 0 (0.0%) | 1,873 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 1 MiB | 1 | 4 | 16 | 1,971 (93.4%) | 139 | 23,355 | 23,355 / 0 / 0 | 2.68 |
| rand-write | 1 MiB | 1 | 16 | 16 | 2,093 (99.1%) | 19 | 5,282 | 1,260 / 1,158 / 2,864 | 9.55 |
| rand-write | 1 MiB | 1 | 64 | 16 | 2,486 (100.0%) | 1 | 3,542 | 67 / 71 / 3,404 | 15.27 |
| rand-write | 1 MiB | 2 | 1 | 16 | 0 (0.0%) | 1,934 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 1 MiB | 2 | 4 | 16 | 2,209 (87.8%) | 306 | 22,593 | 22,593 / 0 / 0 | 2.88 |
| rand-write | 1 MiB | 2 | 16 | 16 | 2,247 (99.1%) | 21 | 8,589 | 3,362 / 1,766 / 3,461 | 7.60 |
| rand-write | 1 MiB | 2 | 64 | 16 | 2,673 (99.9%) | 3 | 4,121 | 925 / 472 / 2,724 | 11.26 |
| rand-write | 1 MiB | 4 | 1 | 16 | 0 (0.0%) | 1,852 | 0 | 0 / 0 / 0 | 0.00 |
| rand-write | 1 MiB | 4 | 4 | 16 | 2,223 (86.7%) | 342 | 24,400 | 24,400 / 0 / 0 | 2.49 |
| rand-write | 1 MiB | 4 | 16 | 16 | 2,494 (98.7%) | 34 | 17,416 | 10,412 / 4,271 / 2,733 | 4.84 |
| rand-write | 1 MiB | 4 | 64 | 16 | 2,681 (99.8%) | 6 | 5,824 | 1,721 / 1,116 / 2,987 | 9.26 |
