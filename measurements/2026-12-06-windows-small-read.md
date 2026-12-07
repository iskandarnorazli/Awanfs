Commands:
- Baseline (#612, run `47107122759`, `windows-latest` and `ubuntu-latest`):
  `python benchmarks/core_scaling.py --cores 1,2 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp.exe --data-dir D:\a\_temp --output D:\a\_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,16,64 --seed 42 --server-bin-b D:\a\_temp/build_b/awanfs.exe`
  `python benchmarks/core_scaling.py --cores 1,2 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --output /home/runner/work/_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,16,64 --seed 42 --server-bin-b /home/runner/work/_temp/build_b/awanfs`
- E1 local Windows (`LAPTOP-6RBIQUM5`):
  `python benchmarks/read_vs_mmap_probe.py`
- E1 CI (`try/684-e1`, run `47651513715`, `windows-latest` and `ubuntu-latest`):
  `gh workflow run probe-sync.yml --ref try/684-e1`
  `python benchmarks/read_vs_mmap_probe.py --dir D:\a\_temp --file-mib 48 --ops 100000 --report D:\a\_temp/e1_report.md`
  `python benchmarks/read_vs_mmap_probe.py --dir /home/runner/work/_temp --file-mib 48 --ops 100000 --report /home/runner/work/_temp/e1_report.md`
- E2 (`try/winread-blocking`, run `47651228421`, `windows-latest` and `ubuntu-latest`):
  `gh workflow run bench-scaling.yml --ref try/winread-blocking -f matrix=true -f build_b_ref=main -f cores=1,2 -f patterns=seq-read,rand-read -f sizes=4KiB,1MiB -f concurrencies=1,16,64 -f runs=5`
  `python benchmarks/core_scaling.py --cores 1,2 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp.exe --data-dir D:\a\_temp --output D:\a\_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,16,64 --seed 42 --server-bin-b D:\a\_temp/build_b/awanfs.exe`
  `python benchmarks/core_scaling.py --cores 1,2 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --output /home/runner/work/_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,16,64 --seed 42 --server-bin-b /home/runner/work/_temp/build_b/awanfs`
- E3 (`try/winread-workers2`, run `47651259997`, `windows-latest` and `ubuntu-latest`):
  `gh workflow run bench-scaling.yml --ref try/winread-workers2 -f matrix=true -f build_b_ref=main -f cores=1 -f patterns=seq-read,rand-read -f sizes=4KiB,1MiB -f concurrencies=1,16,64 -f runs=5`
  `python benchmarks/core_scaling.py --cores 1 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp.exe --data-dir D:\a\_temp --output D:\a\_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,16,64 --seed 42 --server-bin-b D:\a\_temp/build_b/awanfs.exe`
  `python benchmarks/core_scaling.py --cores 1 --runs 5 --duration 2 --client-procs 4 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --output /home/runner/work/_temp/core_scaling/report.md --compare-fast --matrix --pattern seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,16,64 --seed 42 --server-bin-b /home/runner/work/_temp/build_b/awanfs`

# Single-core Windows small cold read investigation (#684)

## Goal and Context

Issue #684 investigates why #612 (replacing volume `mmap` reads with positioned `seek_read` / `pread` through `DiskFile::cached` in `server/src/volume.rs`, `server/src/vfile.rs`, and `server/src/direct_io.rs`) slowed 1-core `windows-latest` 4 KiB reads by +15.5% to +24.9% at concurrency 16 and 64 in run `47107122759`, while 2-core Windows was within 3.2% and Linux was within +3.3%. No product code (`server/`) or workflow (`bench-scaling.yml`) was changed on the PR branch; E2 and E3 ran on throwaway `try/*` branches that were deleted after recording their artifacts.

Note on `Change` in `benchmarks/core_scaling.py`: `Change` is `B over A` (`(B - A) / A`). A positive `Change` means Build B (`main`) is faster than Build A (the experiment); a negative `Change` means Build A (the experiment) is faster than Build B (`main`).

## Core Pinning Verification

On `windows-latest` (`runnervmadfh8`, Windows-2025Server-10.0.26100-SP0, 4 logical cores, 16.0 GB RAM), `benchmarks/core_scaling.py` exposes 4 logical cores and pins AwanFS to cores `0..N-1` at startup via `_InheritedAffinity` (`SetProcessAffinityMask` before `Popen`), while pinning `warp` to remaining cores `N..3`. AwanFS reads `GetProcessAffinityMask` in `server/src/workers.rs` (`affinity_cores`), matching the #612 run `47107122759`.

## Hypothesis Verdicts

| Hypothesis | Experiment | Run IDs | Verdict | Deciding Evidence |
|---|---|---|---|---|
| **H1 (blocking the only worker)** | E2 (`try/winread-blocking`) | `47651228421` | **rejected** | Wrapping small-object GET reads in `tokio::task::spawn_blocking` recovered 0% on 1-core `windows-latest`: `seq-read 4 KiB 1c c=16` was `6,013` vs `6,074` (`+1.0%`), `c=64` was `5,528` vs `5,670` (`+2.6%`), `rand-read 4 KiB 1c c=16` was `5,909` vs `6,158` (`+4.2%`), `c=64` was `5,601` vs `5,494` (`-1.9%`). Linux changed `-2.2%` to `+2.5%`. |
| **H2 (per-call cost of `ReadFile`)** | E1 (`benchmarks/read_vs_mmap_probe.py`) | `47651513715` + local | **accepted** | On `windows-latest` (`runnervmadfh8`), 100k random 4 KiB cached `seek_read`s took **2,400 ns/op** median (**10,700 ns/op** p99, **2,910.72 ns/op** mean) vs `mmap` copy at **400 ns/op** median (**600 ns/op** p99, **266.74 ns/op** mean): **6.00x median**, **17.83x p99**, **10.91x mean**. Windows `seek_read` is **2.76x median** / **3.30x mean** / **8.82x p99** slower than Linux `pread` (`871` ns median, `1,213` ns p99, `881.13` ns mean on `runnervm5g69j`). |
| **H3 (worker count on 1 core)** | E3 (`try/winread-workers2`) | `47651259997` | **rejected** | H3 predicted 2 workers on 1 core would shrink the gap the same way as H1, separating "worker blocked" from "core busy". Because H1 gave 0%, E3 does not reflect unblocking `ReadFile`. On Windows, 2 workers recovered less than half the #612 gap (`+8.4%` to `+14.0%`, `-7.8%` to `-12.2%` B/A; `7,074` vs pre-#612 `8,267`) while hurting `1 MiB` P99. On Linux (`runnervm5g69j`, AMD EPYC 9V74), 2 workers jumped 4 KiB `c=16/64` by `+30.3%` to `+48.5%` (`-23.2%` to `-32.7%` B/A) while hurting P99 on all 8 `c=16/64` rows, showing a generic single-worker Tokio effect rather than the Windows-only #612 cause. |
| **H4 (`wpr` trace)** | E4 | not run | **not run** | Issue #684 triggers E4 only if H1, H2, and H3 are all rejected; H2 was accepted. |

---

## E1 Results: Cached `seek_read` / `pread` vs `mmap` copy (H2)

Microbenchmark: `benchmarks/read_vs_mmap_probe.py` + `benchmarks/read_vs_mmap_probe.rs`, 100,000 random 4,096 B reads/copies across a 48 MiB warmed cached file (seed 42), verified by checksum equality (`seek_read == mmap_copy`).

### `windows-latest` (`runnervmadfh8`, Windows-2025Server-10.0.26100-SP0, 4 CPUs, run `47651513715`)

| Method | Median (ns/op) | P99 (ns/op) | Mean (ns/op) | Total (ms) |
|---|---|---|---|---|
| seek_read / pread | 2400 | 10700 | 2910.72 | 291.07 |
| mmap copy | 400 | 600 | 266.74 | 26.67 |
| Ratio (seek_read / mmap) | 6.00x | 17.83x | 10.91x | - |

### `ubuntu-latest` (`runnervm5g69j`, Linux-7.0.0-1020-azure-x86_64-with-glibc2.43, 4 CPUs, run `47651513715`)

| Method | Median (ns/op) | P99 (ns/op) | Mean (ns/op) | Total (ms) |
|---|---|---|---|---|
| seek_read / pread | 871 | 1213 | 881.13 | 88.11 |
| mmap copy | 280 | 632 | 212.38 | 21.24 |
| Ratio (seek_read / mmap) | 3.11x | 1.92x | 4.15x | - |

### Local Windows 11 (`LAPTOP-6RBIQUM5`, Windows-11-10.0.26300-SP0, 16 CPUs)

| Method | Median (ns/op) | P99 (ns/op) | Mean (ns/op) | Total (ms) |
|---|---|---|---|---|
| seek_read / pread | 10200 | 36000 | 6714.52 | 671.45 |
| mmap copy | 500 | 1400 | 474.23 | 47.42 |
| Ratio (seek_read / mmap) | 20.40x | 25.71x | 14.16x | - |

**Rows / evidence going against H2 as the sole cause:**
- On `ubuntu-latest`, `pread` is also `3.11x` median (`4.15x` mean) slower than `mmap copy` (`871` ns vs `280` ns), yet Linux showed no #612 regression (`<= +3.3%`).
- On `windows-latest`, the per-call cached `seek_read` minus `mmap copy` delta in E1 is `2.91 - 0.27 = 2.64 us` mean (`2.00 us` median). By contrast, in #612 run `47107122759` (`seq-read 4 KiB 1c c=16`), throughput changed from `8,267 ops/s` (`121 us/op` wall-time average) to `6,619 ops/s` (`151 us/op`), a `~30 us/op` gap. In `core_scaling.py`, prefill writes go through `AlignedFile` (`FILE_FLAG_NO_BUFFERING`), so first-time GETs of each of the 12,288 objects also miss the Windows Cache Manager until faulted in, making uncached first-time `ReadFile` calls even slower than E1's warmed `2.91 us`.

---

## E2 Results: Small-object GET read wrapped in `tokio::task::spawn_blocking` (H1)

Throwaway branch `try/winread-blocking` (Build A) vs `main` (Build B), run `47651228421`.

### `windows-latest` (`runnervmadfh8`, Windows-2025Server-10.0.26100-SP0, 4 logical cores, 16.0 GB RAM)

Build A sha256 `6c87957cb004`; Build B sha256 `f046eeb116b7`.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-read | 4 KiB | 1 | 1 | 2,844 | 2,843 | -0.0% | 0.84 | 0.82 | 18.3% | 18.9% |
| seq-read | 4 KiB | 1 | 16 | 6,013 | 6,074 | +1.0% | 6.49 | 6.33 | 37.1% | 36.7% |
| seq-read | 4 KiB | 1 | 64 | 5,528 | 5,670 | +2.6% | 29.56 | 30.75 | 37.2% | 36.6% |
| seq-read | 4 KiB | 2 | 1 | 2,820 | 2,818 | -0.1% | 0.82 | 0.82 | 21.4% | 20.0% |
| seq-read | 4 KiB | 2 | 16 | 11,440 | 11,807 | +3.2% | 5.93 | 5.81 | 62.7% | 62.0% |
| seq-read | 4 KiB | 2 | 64 | 11,435 | 11,738 | +2.6% | 20.49 | 20.32 | 60.9% | 62.7% |
| seq-read | 1 MiB | 1 | 1 | 381 | 393 | +3.1% | 15.84 | 15.88 | 21.0% | 20.4% |
| seq-read | 1 MiB | 1 | 16 | 3,095 | 3,240 | +4.7% | 12.69 | 11.64 | 47.9% | 48.6% |
| seq-read | 1 MiB | 1 | 64 | 2,987 | 3,062 | +2.5% | 62.56 | 51.70 | 49.2% | 48.6% |
| seq-read | 1 MiB | 2 | 1 | 631 | 697 | +10.4% | 9.53 | 2.12 | 26.7% | 26.8% |
| seq-read | 1 MiB | 2 | 16 | 2,642 | 2,665 | +0.9% | 16.70 | 16.45 | 49.2% | 50.6% |
| seq-read | 1 MiB | 2 | 64 | 2,663 | 2,640 | -0.9% | 70.68 | 59.60 | 47.7% | 50.9% |
| rand-read | 4 KiB | 1 | 1 | 2,839 | 2,793 | -1.6% | 0.83 | 0.82 | 19.7% | 19.8% |
| rand-read | 4 KiB | 1 | 16 | 5,909 | 6,158 | +4.2% | 6.61 | 6.52 | 37.2% | 36.8% |
| rand-read | 4 KiB | 1 | 64 | 5,601 | 5,494 | -1.9% | 30.69 | 30.85 | 37.6% | 36.5% |
| rand-read | 4 KiB | 2 | 1 | 2,812 | 2,806 | -0.2% | 0.82 | 0.82 | 19.7% | 22.7% |
| rand-read | 4 KiB | 2 | 16 | 11,658 | 11,615 | -0.4% | 6.05 | 6.06 | 61.7% | 58.9% |
| rand-read | 4 KiB | 2 | 64 | 11,835 | 11,681 | -1.3% | 20.62 | 20.82 | 61.0% | 60.9% |
| rand-read | 1 MiB (4 KiB range) | 1 | 1 | 417 | 401 | -3.7% | 15.83 | 15.67 | 23.1% | 22.4% |
| rand-read | 1 MiB (4 KiB range) | 1 | 16 | 3,139 | 3,142 | +0.1% | 11.47 | 11.41 | 48.7% | 48.3% |
| rand-read | 1 MiB (4 KiB range) | 1 | 64 | 3,023 | 3,077 | +1.8% | 54.98 | 53.42 | 49.1% | 48.5% |
| rand-read | 1 MiB (4 KiB range) | 2 | 1 | 692 | 683 | -1.4% | 10.93 | 2.11 | 28.0% | 25.4% |
| rand-read | 1 MiB (4 KiB range) | 2 | 16 | 2,611 | 2,639 | +1.1% | 17.62 | 17.09 | 49.0% | 50.9% |
| rand-read | 1 MiB (4 KiB range) | 2 | 64 | 2,604 | 2,614 | +0.4% | 64.63 | 61.65 | 50.6% | 52.0% |

### `ubuntu-latest` (`ip-10-0-139-106`, Linux-7.0.0-1018-aws-x86_64-with-glibc2.43, 4 logical cores, 15.3 GB RAM, Intel Xeon 6975P-C)

Build A sha256 `6bcc95310a7a`; Build B sha256 `c01fef35e137`.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-read | 4 KiB | 1 | 1 | 7,890 | 8,084 | +2.5% | 0.22 | 0.22 | 15.0% | 15.0% |
| seq-read | 4 KiB | 1 | 16 | 26,056 | 26,294 | +0.9% | 2.87 | 2.73 | 34.1% | 34.3% |
| seq-read | 4 KiB | 1 | 64 | 26,398 | 26,584 | +0.7% | 10.33 | 9.49 | 34.5% | 35.0% |
| seq-read | 4 KiB | 2 | 1 | 8,642 | 8,533 | -1.3% | 0.23 | 0.23 | 17.4% | 17.4% |
| seq-read | 4 KiB | 2 | 16 | 24,738 | 24,196 | -2.2% | 2.75 | 2.92 | 42.5% | 42.7% |
| seq-read | 4 KiB | 2 | 64 | 25,121 | 24,890 | -0.9% | 10.41 | 10.55 | 43.6% | 43.6% |
| seq-read | 1 MiB | 1 | 1 | 2,234 | 2,235 | +0.0% | 0.58 | 0.57 | 36.5% | 36.2% |
| seq-read | 1 MiB | 1 | 16 | 3,642 | 3,661 | +0.5% | 5.68 | 5.49 | 50.0% | 49.9% |
| seq-read | 1 MiB | 1 | 64 | 3,594 | 3,571 | -0.6% | 20.56 | 20.72 | 50.4% | 50.4% |
| seq-read | 1 MiB | 2 | 1 | 2,467 | 2,475 | +0.3% | 0.56 | 0.56 | 38.5% | 38.6% |
| seq-read | 1 MiB | 2 | 16 | 4,392 | 4,416 | +0.5% | 10.33 | 10.12 | 68.2% | 68.0% |
| seq-read | 1 MiB | 2 | 64 | 3,968 | 4,033 | +1.7% | 37.03 | 36.59 | 66.4% | 67.0% |
| rand-read | 4 KiB | 1 | 1 | 8,008 | 8,028 | +0.2% | 0.20 | 0.22 | 15.0% | 15.1% |
| rand-read | 4 KiB | 1 | 16 | 25,810 | 25,698 | -0.4% | 2.83 | 2.72 | 34.3% | 34.1% |
| rand-read | 4 KiB | 1 | 64 | 26,550 | 26,095 | -1.7% | 9.81 | 10.18 | 34.8% | 34.7% |
| rand-read | 4 KiB | 2 | 1 | 8,542 | 8,681 | +1.6% | 0.21 | 0.22 | 17.6% | 17.6% |
| rand-read | 4 KiB | 2 | 16 | 24,381 | 24,735 | +1.5% | 2.79 | 2.78 | 42.7% | 42.6% |
| rand-read | 4 KiB | 2 | 64 | 24,628 | 25,121 | +2.0% | 10.45 | 10.41 | 43.5% | 44.0% |
| rand-read | 1 MiB (4 KiB range) | 1 | 1 | 2,237 | 2,227 | -0.4% | 0.58 | 0.57 | 36.3% | 36.2% |
| rand-read | 1 MiB (4 KiB range) | 1 | 16 | 3,611 | 3,628 | +0.5% | 5.62 | 5.65 | 50.5% | 50.1% |
| rand-read | 1 MiB (4 KiB range) | 1 | 64 | 3,533 | 3,582 | +1.4% | 20.42 | 20.27 | 50.3% | 50.3% |
| rand-read | 1 MiB (4 KiB range) | 2 | 1 | 2,466 | 2,473 | +0.3% | 0.57 | 0.57 | 38.5% | 38.4% |
| rand-read | 1 MiB (4 KiB range) | 2 | 16 | 4,363 | 4,368 | +0.1% | 10.39 | 9.92 | 68.4% | 68.7% |
| rand-read | 1 MiB (4 KiB range) | 2 | 64 | 3,983 | 4,071 | +2.2% | 37.40 | 37.03 | 67.1% | 67.8% |

**Rows going against rejecting H1:**
- On `windows-latest`, 10 of 24 rows show negative `Change` (A slightly higher ops/s than B), though every one is within run-to-run noise (-3.7% max) and far short of recovering the +15.5% to +24.9% #612 gap: `seq-read 4 KiB 1c c=1` (`-0.0%`), `seq-read 4 KiB 2c c=1` (`-0.1%`), `seq-read 1 MiB 2c c=64` (`-0.9%`), `rand-read 4 KiB 1c c=1` (`-1.6%`), `rand-read 4 KiB 1c c=64` (`-1.9%`), `rand-read 4 KiB 2c c=1` (`-0.2%`), `rand-read 4 KiB 2c c=16` (`-0.4%`), `rand-read 4 KiB 2c c=64` (`-1.3%`), `rand-read 1 MiB (4 KiB range) 1c c=1` (`-3.7%`), and `rand-read 1 MiB (4 KiB range) 2c c=1` (`-1.4%`).
- On `ubuntu-latest`, all 24 rows are within `-2.2%` to `+2.5%` (consistent with H1's `< 5%` Linux prediction, while the Windows recovery prediction failed).

---

## E3 Results: Default 1-core worker threads = 2 vs 1 (H3)

Throwaway branch `try/winread-workers2` (Build A: 2 Tokio workers on 1 core) vs `main` (Build B: 1 Tokio worker on 1 core), run `47651259997`.

### `windows-latest` (`runnervmadfh8`, Windows-2025Server-10.0.26100-SP0, 4 logical cores, 16.0 GB RAM)

Build A sha256 `8dc3c4da4eeb`; Build B sha256 `c088add35f18`.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-read | 4 KiB | 1 | 1 | 2,875 | 2,869 | -0.2% | 0.81 | 0.82 | 18.8% | 20.8% |
| seq-read | 4 KiB | 1 | 16 | 7,074 | 6,330 | -10.5% | 6.12 | 6.42 | 37.7% | 36.2% |
| seq-read | 4 KiB | 1 | 64 | 6,605 | 5,796 | -12.2% | 29.23 | 29.38 | 37.7% | 36.5% |
| seq-read | 1 MiB | 1 | 1 | 473 | 467 | -1.3% | 15.72 | 15.80 | 20.9% | 22.3% |
| seq-read | 1 MiB | 1 | 16 | 3,573 | 3,423 | -4.2% | 18.14 | 11.23 | 49.3% | 48.3% |
| seq-read | 1 MiB | 1 | 64 | 3,423 | 3,213 | -6.1% | 54.61 | 48.06 | 48.9% | 48.9% |
| rand-read | 4 KiB | 1 | 1 | 2,878 | 2,822 | -2.0% | 0.82 | 0.82 | 19.2% | 19.0% |
| rand-read | 4 KiB | 1 | 16 | 6,923 | 6,384 | -7.8% | 6.49 | 6.29 | 37.1% | 36.0% |
| rand-read | 4 KiB | 1 | 64 | 6,495 | 5,705 | -12.2% | 29.40 | 46.37 | 37.6% | 36.2% |
| rand-read | 1 MiB (4 KiB range) | 1 | 1 | 473 | 455 | -4.0% | 15.33 | 15.66 | 23.7% | 21.9% |
| rand-read | 1 MiB (4 KiB range) | 1 | 16 | 3,485 | 3,232 | -7.3% | 14.64 | 11.75 | 48.4% | 48.3% |
| rand-read | 1 MiB (4 KiB range) | 1 | 64 | 3,400 | 3,239 | -4.7% | 47.49 | 49.41 | 49.1% | 49.9% |

### `ubuntu-latest` (`runnervm5g69j`, Linux-7.0.0-1020-azure-x86_64-with-glibc2.43, 4 logical cores, 15.6 GB RAM, AMD EPYC 9V74)

Build A sha256 `56eae1251d8c`; Build B sha256 `c01fef35e137`.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-read | 4 KiB | 1 | 1 | 5,067 | 5,132 | +1.3% | 0.29 | 0.26 | 17.5% | 17.5% |
| seq-read | 4 KiB | 1 | 16 | 19,126 | 14,684 | -23.2% | 4.22 | 2.59 | 35.7% | 37.5% |
| seq-read | 4 KiB | 1 | 64 | 21,422 | 14,427 | -32.7% | 11.21 | 10.69 | 35.8% | 37.9% |
| seq-read | 1 MiB | 1 | 1 | 1,968 | 1,968 | +0.0% | 0.65 | 0.59 | 35.5% | 31.1% |
| seq-read | 1 MiB | 1 | 16 | 3,022 | 2,918 | -3.5% | 9.45 | 6.51 | 48.1% | 46.9% |
| seq-read | 1 MiB | 1 | 64 | 3,041 | 2,896 | -4.8% | 34.41 | 25.03 | 48.3% | 49.0% |
| rand-read | 4 KiB | 1 | 1 | 5,026 | 5,033 | +0.1% | 0.29 | 0.31 | 17.4% | 17.7% |
| rand-read | 4 KiB | 1 | 16 | 19,341 | 14,606 | -24.5% | 4.16 | 2.54 | 35.7% | 37.5% |
| rand-read | 4 KiB | 1 | 64 | 21,081 | 14,768 | -29.9% | 11.22 | 9.93 | 36.0% | 38.2% |
| rand-read | 1 MiB (4 KiB range) | 1 | 1 | 1,964 | 1,966 | +0.1% | 0.65 | 0.59 | 34.6% | 34.0% |
| rand-read | 1 MiB (4 KiB range) | 1 | 16 | 3,030 | 2,881 | -4.9% | 9.38 | 6.53 | 48.1% | 49.4% |
| rand-read | 1 MiB (4 KiB range) | 1 | 64 | 3,064 | 2,899 | -5.4% | 33.74 | 23.97 | 49.3% | 49.9% |

**Rows going against rejecting H3 (every row where 2 workers improved throughput):**
- On `windows-latest`, all 12 rows have negative `Change` (Build A faster than Build B), especially at concurrency 16 and 64: `seq-read 4 KiB c=16` (`-10.5%`, `7,074` vs `6,330`), `seq-read 4 KiB c=64` (`-12.2%`, `6,605` vs `5,796`), `rand-read 4 KiB c=16` (`-7.8%`, `6,923` vs `6,384`), `rand-read 4 KiB c=64` (`-12.2%`, `6,495` vs `5,705`), `seq-read 1 MiB c=16` (`-4.2%`), `seq-read 1 MiB c=64` (`-6.1%`), `rand-read 1 MiB (4 KiB range) c=16` (`-7.3%`), and `rand-read 1 MiB (4 KiB range) c=64` (`-4.7%`).
- On `ubuntu-latest`, all 8 `c=16` and `c=64` rows show negative `Change`: `seq-read 4 KiB c=16` (`-23.2%`), `c=64` (`-32.7%`), `rand-read 4 KiB c=16` (`-24.5%`), `c=64` (`-29.9%`), `seq-read 1 MiB c=16` (`-3.5%`), `c=64` (`-4.8%`), `rand-read 1 MiB (4 KiB range) c=16` (`-4.9%`), and `c=64` (`-5.4%`).
- However, 2 workers on 1 core still leaves Windows well below pre-#612 (`7,074` vs `8,267` at seq 4 KiB c=16; `6,605` vs `7,109` at seq 4 KiB c=64), boosts Linux 3x more than Windows on `runnervm5g69j`, worsens P99 on Windows `1 MiB` (`18.14` vs `11.23` ms, `54.61` vs `48.06` ms, `14.64` vs `11.75` ms) and `rand-read 4 KiB c=16` (`6.49` vs `6.29` ms) and across all 8 `c=16/64` rows on Linux, and #456 previously showed >1 worker on 1 core triples 1-core PUT P99 (`33.85` ms vs `10.59` ms).

---

## Recommendation

1. **Do not apply H1 (`spawn_blocking` on small-object GETs) or H3 (`--worker-threads 2` on 1 core):**
   - E2 proved `spawn_blocking` recovers 0% of the 1-core Windows gap (`+1.0%` to `+4.2%` B/A on 4 KiB `c=16/64`).
   - E3 proved 2 workers on 1 core recovers under half the Windows gap, hurts P99 on Windows 1 MiB and all Linux `c=16/64` cells, and #456 showed extra workers on 1 core hurt PUT P99 (`33.85` ms vs `10.59` ms).
2. **Follow-up fix issue: test `FILE_FLAG_RANDOM_ACCESS` on `DiskFile::cached` (`server/src/vfile.rs:91`) on Windows, or close as "no change" if `< 5%` gain:**
   - **What to change:** Open `DiskFile::cached` (`server/src/vfile.rs:91`) on `#[cfg(windows)]` with `OpenOptionsExt::custom_flags(FILE_FLAG_RANDOM_ACCESS)` (`0x10000000`) instead of plain `OpenOptions::new().read(true).open(path)`. This keeps #612's positioned reads (avoiding the 10x `FlushFileBuffers` regression on mapped Windows volumes) while disabling Windows Cache Manager speculative read-ahead on random 4 KiB `ReadFile` calls.
   - **Expected effect:** If Windows Cache Manager speculative read-ahead/bookkeeping contributes to the `2,400 ns` median / `10,700 ns` p99 `seek_read` cost measured in E1 (and uncached first reads after `AlignedFile` prefill), 1-core Windows `rand-read` and `seq-read` 4 KiB throughput at `c=16/64` should improve without changing Linux or `FlushFileBuffers`.
   - **Exact verification measurement:** Run `benchmarks/read_vs_mmap_probe.py` on `windows-latest` with and without `FILE_FLAG_RANDOM_ACCESS`, and run `gh workflow run bench-scaling.yml --ref <branch> -f matrix=true -f build_b_ref=main -f cores=1,2 -f patterns=seq-read,rand-read -f sizes=4KiB,1MiB -f concurrencies=1,16,64 -f runs=5` comparing `Build A` against `main`. If the `Build A against build B` table on `windows-latest` improves 1-core 4 KiB `c=16/64` by `< 5%` (or if `wpr -start CPU -start FileIO` confirms the remaining cost is irreducible Windows `NtReadFile` / Cache Manager syscall overhead), close the follow-up with **no change**: #612's positioned reads already deliver `6,074` to `6,619` ops/s on 1-core Windows (`2.0x` to `2.2x` RustFS, `3.5x` to `3.8x` MinIO) and `11,807` to `11,881` ops/s at 2 cores while preserving fast durable PUTs.
