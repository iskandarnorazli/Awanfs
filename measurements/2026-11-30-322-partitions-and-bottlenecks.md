`python benchmarks/core_scaling.py --matrix --servers AwanFS --pattern seq-write,seq-read --sizes 4KiB,1MiB --concurrencies 16,64,256 --cores 1,2,4,8 --runs 2 --duration 3 --client-procs 4 --no-compare-fast --skip-sync-probe --no-fetch-minio --seed 42` (workflow `.github/workflows/proto-322.yml` on unmerged `proto/322-partitions`, run `46262101160`, laptop `[self-hosted, bench]`); `python -u benchmarks/core_scaling.py --ceiling-probe --ceiling-procs 1,4,8 --ceiling-concurrency 64` and `python benchmarks/proto/bottleneck.py --server server/target/release/awanfs.exe --warp warp/warp.exe --duration 20` (workflow `.github/workflows/exp-322.yml` on unmerged `exp/322-bottlenecks`, run `46278944281`); `python benchmarks/proto/bottleneck.py --server server/target/release/awanfs --warp warp/warp --duration 30 --profile` + `python benchmarks/proto/folded_summary.py` (run `46280270232`, `ubuntu-latest`)

# Partition Prototype and Bottleneck Measurements (#322)

These three experiment runs evaluated whether sharding a single AwanFS node into independent partitions (`AWANFS_PROTO_PARTITIONS=1|2|4` on `C:` NVMe and split across `C:` + `D:` USB SSD) improves scaling, and where CPU and off-CPU time actually go per request on PUT (`group` and `fast`) and GET.

---

## 1. Throwaway Partition Prototype (Run `46262101160`, Laptop NVMe `C:` vs USB SSD `D:`)

Alternating two-build comparisons (`Build A` vs `Build B`, 2 runs x 3s per cell, Python harness, 4 client procs):
- **Sync probe (`benchmarks/sync_probe.py`):** completed all 16 variants on `C:`, then stopped on `D:\awanfs-bench\probe_d` at `flush, preallocated` with `OSError: [Errno 9] Bad file descriptor` (tracked separately in #555).
- **`d1_alone` (`AWANFS_PROTO_PARTITIONS=1` on `D:\awanfs-bench`):** `not measured` across all cells (4 KiB prefill timed out on the USB SSD: 3791/12288, 8006/12288, 8057/12288, 7609/12288).

### 1a. `c2_vs_c1`: A `[AWANFS_PROTO_PARTITIONS=2]` vs B `[AWANFS_PROTO_PARTITIONS=1]` on `C:`

## Build A against build B
| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 16 | 2,176 | 2,741 | +26.0% | 13.47 | 10.64 | 90.4% | 89.1% |
| seq-write | 4 KiB | 1 | 64 | 2,421 | 2,778 | +14.7% | 43.21 | 36.46 | 87.5% | 91.1% |
| seq-write | 4 KiB | 1 | 256 | 2,091 | 2,489 | +19.1% | 405.17 | 640.53 | 87.4% | 91.1% |
| seq-write | 4 KiB | 2 | 16 | 4,201 | 4,883 | +16.2% | 7.29 | 6.94 | 152.5% | 151.7% |
| seq-write | 4 KiB | 2 | 64 | 5,058 | 5,370 | +6.2% | 22.99 | 21.73 | 176.6% | 178.2% |
| seq-write | 4 KiB | 2 | 256 | 4,813 | 4,649 | -3.4% | 93.54 | 172.33 | 174.5% | 163.6% |
| seq-write | 4 KiB | 4 | 16 | 2,562 | 5,474 | +113.6% | 22.03 | 6.49 | 99.1% | 185.4% |
| seq-write | 4 KiB | 4 | 64 | 5,417 | 9,171 | +69.3% | 40.86 | 13.55 | 192.4% | 304.4% |
| seq-write | 4 KiB | 4 | 256 | 6,981 | 8,087 | +15.8% | 153.46 | 102.63 | 261.9% | 297.7% |
| seq-write | 4 KiB | 8 | 16 | 4,863 | 5,052 | +3.9% | 6.69 | 11.41 | 245.7% | 207.8% |
| seq-write | 4 KiB | 8 | 64 | 9,703 | 9,973 | +2.8% | 14.18 | 14.40 | 434.4% | 395.9% |
| seq-write | 4 KiB | 8 | 256 | 10,665 | 11,115 | +4.2% | 65.96 | 55.04 | 485.9% | 424.7% |
| seq-write | 1 MiB | 1 | 16 | 218 | 217 | -0.3% | 140.35 | 140.68 | 94.4% | 95.3% |
| seq-write | 1 MiB | 1 | 64 | 214 | 214 | -0.0% | 426.93 | 425.49 | 95.7% | 94.7% |
| seq-write | 1 MiB | 1 | 256 | 200 | 205 | +2.5% | 2859.57 | 2610.29 | 95.6% | 92.9% |
| seq-write | 1 MiB | 2 | 16 | 337 | 316 | -6.3% | 84.75 | 93.48 | 188.9% | 183.0% |
| seq-write | 1 MiB | 2 | 64 | 333 | 323 | -2.9% | 278.67 | 306.68 | 189.3% | 183.5% |
| seq-write | 1 MiB | 2 | 256 | 314 | 292 | -6.9% | 2035.87 | 2379.10 | 184.1% | 181.9% |
| seq-write | 1 MiB | 4 | 16 | 553 | 541 | -2.2% | 58.40 | 59.93 | 353.3% | 335.8% |
| seq-write | 1 MiB | 4 | 64 | 531 | 529 | -0.5% | 200.20 | 272.44 | 359.6% | 342.4% |
| seq-write | 1 MiB | 4 | 256 | 428 | 198 | -53.7% | 1421.05 | 4193.56 | 287.7% | 125.2% |
| seq-write | 1 MiB | 8 | 16 | 631 | 580 | -8.2% | 107.16 | 58.96 | 500.8% | 430.7% |
| seq-write | 1 MiB | 8 | 64 | 720 | 610 | -15.3% | 270.14 | 272.78 | 606.0% | 463.5% |
| seq-write | 1 MiB | 8 | 256 | 306 | 140 | -54.2% | 2359.70 | 3925.95 | 249.9% | 97.9% |
| seq-read | 4 KiB | 1 | 16 | 9,124 | 9,372 | +2.7% | 4.59 | 4.18 | 92.8% | 91.2% |
| seq-read | 4 KiB | 1 | 64 | 8,960 | 9,094 | +1.5% | 18.39 | 17.60 | 91.5% | 94.2% |
| seq-read | 4 KiB | 1 | 256 | 8,526 | 8,763 | +2.8% | 43.66 | 44.07 | 93.4% | 95.8% |
| seq-read | 4 KiB | 2 | 16 | 13,730 | 12,855 | -6.4% | 2.19 | 2.39 | 179.8% | 181.5% |
| seq-read | 4 KiB | 2 | 64 | 13,316 | 13,010 | -2.3% | 10.23 | 10.47 | 179.5% | 181.2% |
| seq-read | 4 KiB | 2 | 256 | 12,449 | 12,173 | -2.2% | 37.98 | 38.59 | 180.0% | 174.0% |
| seq-read | 4 KiB | 4 | 16 | 14,615 | 14,588 | -0.2% | 2.52 | 2.49 | 225.6% | 225.8% |
| seq-read | 4 KiB | 4 | 64 | 14,375 | 13,567 | -5.6% | 11.62 | 13.47 | 236.9% | 223.6% |
| seq-read | 4 KiB | 4 | 256 | 13,486 | 13,419 | -0.5% | 54.02 | 56.46 | 213.4% | 227.2% |
| seq-read | 4 KiB | 8 | 16 | 14,827 | 14,409 | -2.8% | 3.09 | 3.52 | 259.4% | 248.9% |
| seq-read | 4 KiB | 8 | 64 | 13,761 | 12,882 | -6.4% | 14.05 | 18.07 | 240.2% | 223.7% |
| seq-read | 4 KiB | 8 | 256 | 13,210 | 13,287 | +0.6% | 67.30 | 66.54 | 250.0% | 246.7% |
| seq-read | 1 MiB | 1 | 16 | 1,584 | 1,597 | +0.8% | 21.51 | 20.87 | 91.6% | 92.4% |
| seq-read | 1 MiB | 1 | 64 | 1,593 | 1,550 | -2.7% | 94.04 | 100.00 | 94.5% | 92.3% |
| seq-read | 1 MiB | 1 | 256 | 1,564 | 1,493 | -4.5% | 642.11 | 674.39 | 94.2% | 91.4% |
| seq-read | 1 MiB | 2 | 16 | 1,836 | 1,767 | -3.8% | 17.80 | 18.80 | 184.6% | 182.9% |
| seq-read | 1 MiB | 2 | 64 | 1,824 | 1,802 | -1.2% | 66.29 | 65.69 | 187.1% | 187.2% |
| seq-read | 1 MiB | 2 | 256 | 1,726 | 1,776 | +2.9% | 656.10 | 669.51 | 186.6% | 183.6% |
| seq-read | 1 MiB | 4 | 16 | 1,964 | 1,886 | -4.0% | 21.90 | 22.08 | 251.0% | 240.4% |
| seq-read | 1 MiB | 4 | 64 | 1,894 | 1,989 | +5.0% | 72.03 | 65.13 | 254.4% | 259.1% |
| seq-read | 1 MiB | 4 | 256 | 1,832 | 1,852 | +1.1% | 646.73 | 641.59 | 254.4% | 261.9% |
| seq-read | 1 MiB | 8 | 16 | 1,927 | 1,926 | -0.0% | 17.97 | 18.97 | 260.1% | 256.6% |
| seq-read | 1 MiB | 8 | 64 | 1,995 | 1,921 | -3.7% | 51.11 | 60.02 | 270.5% | 264.6% |
| seq-read | 1 MiB | 8 | 256 | 1,861 | 1,852 | -0.5% | 412.66 | 474.48 | 267.2% | 270.0% |

### 1b. `c4_vs_c1`: A `[AWANFS_PROTO_PARTITIONS=4]` vs B `[AWANFS_PROTO_PARTITIONS=1]` on `C:`

## Build A against build B
| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 16 | 1,616 | 2,483 | +53.7% | 22.93 | 12.26 | 89.5% | 89.5% |
| seq-write | 4 KiB | 1 | 64 | 1,739 | 2,655 | +52.6% | 62.39 | 38.09 | 87.6% | 89.7% |
| seq-write | 4 KiB | 1 | 256 | 1,666 | 2,291 | +37.5% | 714.20 | 652.17 | 92.8% | 89.8% |
| seq-write | 4 KiB | 2 | 16 | 3,249 | 4,460 | +37.3% | 10.15 | 12.88 | 158.5% | 144.8% |
| seq-write | 4 KiB | 2 | 64 | 3,685 | 5,221 | +41.7% | 66.36 | 24.56 | 167.4% | 171.7% |
| seq-write | 4 KiB | 2 | 256 | 4,150 | 5,208 | +25.5% | 125.33 | 94.39 | 176.6% | 179.8% |
| seq-write | 4 KiB | 4 | 16 | 3,787 | 3,442 | -9.1% | 8.21 | 27.88 | 209.8% | 110.8% |
| seq-write | 4 KiB | 4 | 64 | 7,724 | 5,844 | -24.3% | 15.57 | 36.55 | 324.3% | 185.3% |
| seq-write | 4 KiB | 4 | 256 | 8,079 | 5,957 | -26.3% | 72.00 | 306.93 | 334.2% | 197.0% |
| seq-write | 4 KiB | 8 | 16 | 3,753 | 6,073 | +61.8% | 8.08 | 5.31 | 224.6% | 224.8% |
| seq-write | 4 KiB | 8 | 64 | 9,491 | 10,388 | +9.5% | 13.08 | 12.51 | 498.9% | 423.4% |
| seq-write | 4 KiB | 8 | 256 | 10,353 | 11,372 | +9.8% | 67.22 | 47.08 | 504.9% | 427.2% |
| seq-write | 1 MiB | 1 | 16 | 167 | 201 | +20.7% | 186.49 | 169.26 | 89.2% | 94.6% |
| seq-write | 1 MiB | 1 | 64 | 196 | 198 | +1.2% | 503.74 | 531.47 | 95.4% | 89.8% |
| seq-write | 1 MiB | 1 | 256 | 196 | 196 | +0.1% | 2694.04 | 2876.41 | 96.1% | 94.8% |
| seq-write | 1 MiB | 2 | 16 | 324 | 326 | +0.7% | 86.60 | 87.66 | 188.1% | 182.4% |
| seq-write | 1 MiB | 2 | 64 | 320 | 324 | +1.5% | 294.62 | 293.23 | 189.3% | 187.6% |
| seq-write | 1 MiB | 2 | 256 | 304 | 321 | +5.4% | 2101.80 | 1808.08 | 183.1% | 185.9% |
| seq-write | 1 MiB | 4 | 16 | 557 | 288 | -48.3% | 56.08 | 325.78 | 365.7% | 174.9% |
| seq-write | 1 MiB | 4 | 64 | 543 | 292 | -46.1% | 252.22 | 1786.77 | 357.6% | 186.1% |
| seq-write | 1 MiB | 4 | 256 | 127 | 211 | +65.8% | 4526.90 | 4583.10 | 74.1% | 133.3% |
| seq-write | 1 MiB | 8 | 16 | 770 | 610 | -20.8% | 45.75 | 57.54 | 654.2% | 440.5% |
| seq-write | 1 MiB | 8 | 64 | 551 | 632 | +14.8% | 508.19 | 293.69 | 484.5% | 486.2% |
| seq-write | 1 MiB | 8 | 256 | 185 | 208 | +12.0% | 2528.96 | 2834.00 | 129.9% | 147.2% |
| seq-read | 4 KiB | 1 | 16 | 8,995 | 9,008 | +0.1% | 5.17 | 5.30 | 93.5% | 93.0% |
| seq-read | 4 KiB | 1 | 64 | 8,524 | 8,870 | +4.1% | 20.87 | 18.94 | 90.2% | 95.0% |
| seq-read | 4 KiB | 1 | 256 | 8,013 | 8,315 | +3.8% | 74.61 | 51.79 | 91.2% | 94.2% |
| seq-read | 4 KiB | 2 | 16 | 13,790 | 12,805 | -7.1% | 2.32 | 2.41 | 182.4% | 178.9% |
| seq-read | 4 KiB | 2 | 64 | 13,165 | 13,099 | -0.5% | 10.73 | 10.17 | 177.4% | 180.1% |
| seq-read | 4 KiB | 2 | 256 | 11,346 | 12,470 | +9.9% | 68.05 | 34.80 | 166.6% | 174.1% |
| seq-read | 4 KiB | 4 | 16 | 15,446 | 14,938 | -3.3% | 2.28 | 2.43 | 234.4% | 219.7% |
| seq-read | 4 KiB | 4 | 64 | 14,162 | 14,340 | +1.3% | 12.31 | 11.11 | 227.1% | 216.7% |
| seq-read | 4 KiB | 4 | 256 | 13,887 | 13,850 | -0.3% | 52.33 | 48.85 | 232.2% | 227.5% |
| seq-read | 4 KiB | 8 | 16 | 14,944 | 14,577 | -2.5% | 3.11 | 3.23 | 246.9% | 242.9% |
| seq-read | 4 KiB | 8 | 64 | 14,121 | 14,039 | -0.6% | 12.90 | 12.50 | 235.8% | 226.7% |
| seq-read | 4 KiB | 8 | 256 | 13,935 | 13,917 | -0.1% | 56.90 | 61.45 | 250.3% | 241.7% |
| seq-read | 1 MiB | 1 | 16 | 1,557 | 1,550 | -0.5% | 23.94 | 23.50 | 90.1% | 94.5% |
| seq-read | 1 MiB | 1 | 64 | 1,441 | 1,568 | +8.8% | 169.53 | 102.98 | 89.4% | 92.1% |
| seq-read | 1 MiB | 1 | 256 | 1,427 | 1,509 | +5.7% | 694.40 | 664.08 | 89.7% | 94.4% |
| seq-read | 1 MiB | 2 | 16 | 1,654 | 1,812 | +9.6% | 23.45 | 17.99 | 183.7% | 186.4% |
| seq-read | 1 MiB | 2 | 64 | 1,786 | 1,789 | +0.2% | 68.25 | 66.40 | 183.9% | 185.9% |
| seq-read | 1 MiB | 2 | 256 | 1,760 | 1,778 | +1.0% | 704.06 | 653.94 | 187.6% | 184.6% |
| seq-read | 1 MiB | 4 | 16 | 1,950 | 1,999 | +2.5% | 21.10 | 15.93 | 247.1% | 240.8% |
| seq-read | 1 MiB | 4 | 64 | 2,004 | 2,025 | +1.1% | 72.82 | 63.83 | 253.3% | 246.7% |
| seq-read | 1 MiB | 4 | 256 | 1,953 | 1,985 | +1.6% | 457.37 | 459.41 | 258.5% | 254.6% |
| seq-read | 1 MiB | 8 | 16 | 1,994 | 2,042 | +2.4% | 16.92 | 14.20 | 259.8% | 276.2% |
| seq-read | 1 MiB | 8 | 64 | 1,953 | 2,039 | +4.4% | 65.52 | 55.73 | 277.8% | 271.5% |
| seq-read | 1 MiB | 8 | 256 | 1,996 | 1,998 | +0.1% | 619.88 | 617.25 | 276.3% | 267.1% |

### 1c. `split2_vs_c1`: A `[AWANFS_PROTO_PARTITIONS=2; AWANFS_PROTO_ROOTS=D:\awanfs-bench]` vs B `[AWANFS_PROTO_PARTITIONS=1]` on `C:`

Note: `split2_vs_c1` 1-core rows were not measured (prefill timed out on the USB disk). Writes routed across `D:` collapsed to 49-56 ops/s (4 KiB) and 16-20 ops/s (1 MiB) due to `D:` flush latency.

## Build A against build B
| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 2 | 16 | 51 | 5,012 | +9634.4% | 1009.43 | 6.32 | 6.8% | 150.1% |
| seq-write | 4 KiB | 2 | 64 | 51 | 5,783 | +11247.1% | 2008.51 | 19.43 | 7.4% | 176.3% |
| seq-write | 4 KiB | 2 | 256 | 49 | 5,547 | +11215.7% | 6025.44 | 83.66 | 7.0% | 179.2% |
| seq-write | 4 KiB | 4 | 16 | 56 | 6,044 | +10698.5% | 1038.08 | 5.41 | 6.0% | 198.6% |
| seq-write | 4 KiB | 4 | 64 | 52 | 9,236 | +17673.8% | 2289.67 | 13.51 | 10.0% | 301.8% |
| seq-write | 4 KiB | 4 | 256 | 51 | 9,363 | +18244.4% | 6053.22 | 57.38 | 6.9% | 317.0% |
| seq-write | 4 KiB | 8 | 16 | 56 | 3,688 | +6440.8% | 1194.26 | 29.59 | 6.2% | 131.0% |
| seq-write | 4 KiB | 8 | 64 | 52 | 6,601 | +12577.9% | 2893.71 | 41.21 | 6.7% | 246.8% |
| seq-write | 4 KiB | 8 | 256 | 50 | 7,599 | +15041.1% | 6736.26 | 287.36 | 6.3% | 254.7% |
| seq-write | 1 MiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 2 | 16 | 16 | 335 | +1932.5% | 1983.63 | 82.00 | 9.7% | 187.5% |
| seq-write | 1 MiB | 2 | 64 | 16 | 337 | +2005.4% | 5501.55 | 271.98 | 8.8% | 186.1% |
| seq-write | 1 MiB | 2 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 4 | 16 | 20 | 566 | +2753.2% | 1928.13 | 54.43 | 12.3% | 346.6% |
| seq-write | 1 MiB | 4 | 64 | 18 | 449 | +2375.1% | 4615.47 | 363.93 | 11.8% | 270.1% |
| seq-write | 1 MiB | 4 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 8 | 16 | 20 | 493 | +2416.1% | 2524.75 | 365.07 | 14.0% | 365.5% |
| seq-write | 1 MiB | 8 | 64 | 17 | 677 | +3834.3% | 6030.22 | 171.04 | 11.2% | 492.7% |
| seq-write | 1 MiB | 8 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 2 | 16 | 14,979 | 13,431 | -10.3% | 1.98 | 2.25 | 187.1% | 184.1% |
| seq-read | 4 KiB | 2 | 64 | 13,888 | 13,408 | -3.5% | 9.40 | 9.86 | 179.9% | 183.3% |
| seq-read | 4 KiB | 2 | 256 | 13,024 | 12,500 | -4.0% | 34.59 | 38.29 | 183.2% | 181.0% |
| seq-read | 4 KiB | 4 | 16 | 16,396 | 15,794 | -3.7% | 2.13 | 2.23 | 235.8% | 225.8% |
| seq-read | 4 KiB | 4 | 64 | 15,335 | 14,842 | -3.2% | 10.27 | 10.66 | 223.7% | 230.0% |
| seq-read | 4 KiB | 4 | 256 | 14,969 | 14,276 | -4.6% | 45.79 | 48.31 | 226.3% | 220.0% |
| seq-read | 4 KiB | 8 | 16 | 16,496 | 15,494 | -6.1% | 2.78 | 3.01 | 247.0% | 245.9% |
| seq-read | 4 KiB | 8 | 64 | 15,328 | 15,136 | -1.3% | 13.17 | 14.27 | 246.9% | 237.0% |
| seq-read | 4 KiB | 8 | 256 | 15,090 | 14,740 | -2.3% | 55.95 | 59.91 | 265.3% | 240.2% |
| seq-read | 1 MiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 2 | 16 | 1,947 | 1,846 | -5.2% | 16.26 | 16.85 | 188.4% | 188.7% |
| seq-read | 1 MiB | 2 | 64 | 1,917 | 1,822 | -5.0% | 61.61 | 66.35 | 187.4% | 189.1% |
| seq-read | 1 MiB | 2 | 256 | 1,881 | 1,753 | -6.8% | 428.63 | 720.75 | 187.7% | 184.1% |
| seq-read | 1 MiB | 4 | 16 | 2,119 | 2,030 | -4.2% | 15.93 | 16.19 | 251.8% | 250.5% |
| seq-read | 1 MiB | 4 | 64 | 2,091 | 2,044 | -2.3% | 62.77 | 65.46 | 269.9% | 251.4% |
| seq-read | 1 MiB | 4 | 256 | 2,073 | 2,015 | -2.8% | 433.84 | 623.00 | 262.0% | 252.3% |
| seq-read | 1 MiB | 8 | 16 | 1,985 | 2,009 | +1.2% | 15.53 | 14.56 | 262.5% | 265.1% |
| seq-read | 1 MiB | 8 | 64 | 2,018 | 1,991 | -1.4% | 45.22 | 53.78 | 274.2% | 256.6% |
| seq-read | 1 MiB | 8 | 256 | 2,003 | 1,972 | -1.6% | 436.29 | 400.71 | 271.5% | 266.6% |

### 1d. `split4_vs_c1`: A `[AWANFS_PROTO_PARTITIONS=4; AWANFS_PROTO_ROOTS=D:\awanfs-bench,...]` vs B `[AWANFS_PROTO_PARTITIONS=1]` on `C:`

Note: `split4_vs_c1` 1-core and 2-core rows were not measured.

## Build A against build B
| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 2 | 16 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 2 | 64 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 2 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 4 KiB | 4 | 16 | 36 | 5,141 | +14297.4% | 1564.79 | 7.10 | 5.1% | 181.4% |
| seq-write | 4 KiB | 4 | 64 | 36 | 9,150 | +24977.9% | 3166.56 | 12.98 | 3.8% | 286.4% |
| seq-write | 4 KiB | 4 | 256 | 40 | 8,738 | +21482.0% | 8098.77 | 61.72 | 5.7% | 312.6% |
| seq-write | 4 KiB | 8 | 16 | 39 | 6,010 | +15249.8% | 1627.56 | 5.43 | 7.3% | 260.8% |
| seq-write | 4 KiB | 8 | 64 | 51 | 10,875 | +21374.7% | 2832.52 | 11.98 | 4.5% | 404.1% |
| seq-write | 4 KiB | 8 | 256 | 47 | 11,859 | +25137.9% | 7876.15 | 47.78 | 8.2% | 423.4% |
| seq-write | 1 MiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 2 | 16 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 2 | 64 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 2 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 4 | 16 | 16 | 548 | +3400.2% | 3039.24 | 59.78 | 8.7% | 343.8% |
| seq-write | 1 MiB | 4 | 64 | 14 | 345 | +2295.7% | 5770.28 | 574.91 | 10.1% | 216.1% |
| seq-write | 1 MiB | 4 | 256 | not measured | not measured | - | - | - | - | - |
| seq-write | 1 MiB | 8 | 16 | 18 | 522 | +2728.0% | 3378.20 | 131.08 | 11.5% | 381.2% |
| seq-write | 1 MiB | 8 | 64 | 14 | 673 | +4547.7% | 7123.78 | 174.22 | 10.2% | 503.5% |
| seq-write | 1 MiB | 8 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 2 | 16 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 2 | 64 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 2 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 4 KiB | 4 | 16 | 16,828 | 14,690 | -12.7% | 2.05 | 2.50 | 228.8% | 224.4% |
| seq-read | 4 KiB | 4 | 64 | 15,531 | 14,640 | -5.7% | 10.16 | 12.06 | 242.0% | 225.2% |
| seq-read | 4 KiB | 4 | 256 | 14,838 | 14,377 | -3.1% | 44.74 | 50.13 | 227.5% | 219.9% |
| seq-read | 4 KiB | 8 | 16 | 16,436 | 15,476 | -5.8% | 2.92 | 3.09 | 240.2% | 271.1% |
| seq-read | 4 KiB | 8 | 64 | 15,202 | 15,060 | -0.9% | 12.07 | 14.20 | 243.0% | 244.3% |
| seq-read | 4 KiB | 8 | 256 | 15,186 | 14,269 | -6.0% | 57.68 | 58.97 | 236.2% | 239.9% |
| seq-read | 1 MiB | 1 | 16 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 1 | 64 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 1 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 2 | 16 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 2 | 64 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 2 | 256 | not measured | not measured | - | - | - | - | - |
| seq-read | 1 MiB | 4 | 16 | 2,102 | 2,095 | -0.3% | 17.96 | 15.51 | 257.6% | 252.6% |
| seq-read | 1 MiB | 4 | 64 | 2,061 | 1,986 | -3.6% | 71.05 | 66.00 | 258.1% | 254.3% |
| seq-read | 1 MiB | 4 | 256 | 2,037 | 1,945 | -4.5% | 411.57 | 648.36 | 261.5% | 253.8% |
| seq-read | 1 MiB | 8 | 16 | 2,060 | 1,988 | -3.5% | 15.37 | 15.08 | 272.4% | 273.6% |
| seq-read | 1 MiB | 8 | 64 | 2,030 | 2,029 | -0.1% | 62.02 | 49.59 | 278.4% | 266.6% |
| seq-read | 1 MiB | 8 | 256 | 2,006 | 1,920 | -4.3% | 444.51 | 449.18 | 280.2% | 268.0% |

---

## 2. Python Client Ceiling Probe & `warp` Core Scaling (Run `46278944281`)

### 2a. Python Load Generator Ceiling Probe (Laptop, Trivial Local HTTP Server, 4 KiB, c=64)

Machine: `LAPTOP-6RBIQUM5` (`Windows-11-10.0.26300-SP0`, 16 logical cores / 8 physical cores `[[0,1],[2,3],...,[14,15]]`, 31.4 GB RAM, `AMD64 Family 25 Model 80 Stepping 0`, `AuthenticAMD`).

| Workload | Concurrency | Client Procs | Client Cores | ops/s | MiB/s | P50 (ms) | P99 (ms) | Client CPU % | Server CPU % | Speedup vs 1 proc |
|---|---|---|---|---|---|---|---|---|---|---|
| PUT 4 KiB | 64 | 1 | 16 | 6,389 | 24.96 | 9.13 | 23.37 | 138.7% (9%) | 22.9% | 1.00x |
| PUT 4 KiB | 64 | 4 | 16 | 16,750 | 65.43 | 3.49 | 8.88 | 553.0% (35%) | 76.6% | 2.62x |
| PUT 4 KiB | 64 | 8 | 16 | 25,516 | 99.67 | 1.97 | 9.50 | 949.7% (59%) | 136.6% | 3.99x |
| GET 4 KiB | 64 | 1 | 16 | 7,325 | 28.61 | 7.66 | 24.41 | 131.6% (8%) | 15.5% | 1.00x |
| GET 4 KiB | 64 | 4 | 16 | 19,546 | 76.35 | 2.89 | 8.66 | 522.3% (33%) | 63.0% | 2.67x |
| GET 4 KiB | 64 | 8 | 16 | 29,445 | 115.02 | 1.68 | 8.71 | 912.8% (57%) | 123.6% | 4.02x |

- The 4-process Python harness plateaus at 19,546 GET ops/s against a trivial no-op server, masking AwanFS's true GET throughput.

### 2b. `warp` against AwanFS by Physical Cores (Laptop, 4 KiB, c=64, 20s)

| Config | Server CPUs | Client CPUs | Workload | warp obj/s | Server CPU % |
|---|---|---|---|---|---|
| phys1 | [0, 1] | [8, 9, 10, 11, 12, 13, 14, 15] | put-group | 4765.3 | 153.6 |
| phys1 | [0, 1] | [8, 9, 10, 11, 12, 13, 14, 15] | put-fast | 6906.24 | 148.6 |
| phys1 | [0, 1] | [8, 9, 10, 11, 12, 13, 14, 15] | get | 15456.01 | 156.3 |
| phys2 | [0, 1, 2, 3] | [8, 9, 10, 11, 12, 13, 14, 15] | put-group | 8430.78 | 271.9 |
| phys2 | [0, 1, 2, 3] | [8, 9, 10, 11, 12, 13, 14, 15] | put-fast | 11061.03 | 264.3 |
| phys2 | [0, 1, 2, 3] | [8, 9, 10, 11, 12, 13, 14, 15] | get | 24466.12 | 266.7 |
| phys4 | [0, 1, 2, 3, 4, 5, 6, 7] | [8, 9, 10, 11, 12, 13, 14, 15] | put-group | 10571.9 | 380.6 |
| phys4 | [0, 1, 2, 3, 4, 5, 6, 7] | [8, 9, 10, 11, 12, 13, 14, 15] | put-fast | 13058.33 | 361.6 |
| phys4 | [0, 1, 2, 3, 4, 5, 6, 7] | [8, 9, 10, 11, 12, 13, 14, 15] | get | 31003.28 | 392.7 |
| phys4_1t | [0, 2, 4, 6] | [8, 9, 10, 11, 12, 13, 14, 15] | put-group | 9452.21 | 276.0 |
| phys4_1t | [0, 2, 4, 6] | [8, 9, 10, 11, 12, 13, 14, 15] | put-fast | 12641.08 | 261.8 |
| phys4_1t | [0, 2, 4, 6] | [8, 9, 10, 11, 12, 13, 14, 15] | get | 28889.0 | 252.4 |
| phys4_client2 | [0, 1, 2, 3, 4, 5, 6, 7] | [12, 13, 14, 15] | put-group | 9728.16 | 365.3 |
| phys4_client2 | [0, 1, 2, 3, 4, 5, 6, 7] | [12, 13, 14, 15] | put-fast | 11621.46 | 315.9 |
| phys4_client2 | [0, 1, 2, 3, 4, 5, 6, 7] | [12, 13, 14, 15] | get | 19861.0 | 239.5 |

- Beyond 4 physical cores (6 or 8 physical cores on one host with load generator on a second host): **not measured**.
- Mixed PUT/GET, 64 KiB, and >1M-object cold-GET `warp` runs: **not measured** here.

### 2c. Hosted Linux Baseline (`ubuntu-latest`, 4 vCPU / 2 physical cores `[[0,1],[2,3]]`, `phys1` vs `warp`)

Run `46278944281` (30s):

| Config | Server CPUs | Client CPUs | Workload | warp obj/s | Server CPU % |
|---|---|---|---|---|---|
| phys1 | [0, 1] | [2, 3] | put-group | 4976.08 | 122.9 |
| phys1 | [0, 1] | [2, 3] | put-fast | 7745.69 | 124.9 |
| phys1 | [0, 1] | [2, 3] | get | 12952.13 | 82.6 |

---

## 3. Linux On-CPU (`perf`) & Off-CPU (`offcputime`) Profile Summaries (Run `46280270232`, `ubuntu-latest`, 30s)

### Throughput during profiling run (`phys1`, server `[0, 1]`, `warp` `[2, 3]`)

| Config | Server CPUs | Client CPUs | Workload | warp obj/s | Server CPU % |
|---|---|---|---|---|---|
| phys1 | [0, 1] | [2, 3] | put-group | 5020.31 | 124.6 |
| phys1 | [0, 1] | [2, 3] | put-fast | 7564.27 | 123.7 |
| phys1 | [0, 1] | [2, 3] | get | 12786.86 | 84.8 |

### Profile totals and top stacks (`folded_summary.py`)

- **`phys1_get.oncpu.folded`:** `9,616,616,607` samples (or microseconds), `2,856` distinct stacks
  - Self top frames: `16.37%` `[libc.so.6]`, `2.47%` `_raw_spin_unlock_irqrestore`, `2.27%` `malloc`, `1.69%` `finish_task_switch.isra.0`, `1.43%` `cfree`, `1.27%` `{closure#0}`, `1.08%` `from_bytes`, `0.99%` `fmt`, `0.83%` `estimated_capacity`, `0.79%` `core::fmt::write`, `0.76%` `__rust_no_alloc_shim_is_unstable_v2`, `0.73%` `__rust_dealloc`, `0.71%` `alloc::fmt::format::format_inner`, `0.53%` `__rust_alloc`, `0.52%` `realloc`.
  - Inclusive frames: `51.23%` `handle_s3_request`, `29.43%` `hyper::proto::h1::io::Buffered`, `20.98%` `poll_flush`, `16.58%` `ops::authenticate`, `15.33%` `auth::authenticate_with`, `12.75%` `ops::execute`, `11.59%` `hyper::proto::h1::conn::Conn`, `10.74%` `get_or_head_object`, `4.03%` `ops::authorize`, `3.21%` `compute_sigv4_signature`, `3.20%` `resolve_bucket`.
  - Heaviest stack: `7.23%` `x64_sys_call;__x64_sys_writev;tcp_sendmsg;...`, `4.00%` hyper reactor `poll`, `2.14%` `Vec::reserve -> grow_amortized`.

- **`phys1_get.offcpu.folded`:** `9,056,614` samples (microseconds), `313` distinct stacks
  - Inclusive: `67.68%` `futex_wait`, heaviest stacks: `67.61%` Tokio `park_condvar`, `30.18%` Tokio IO driver `epoll_wait`. No significant mutex/lock contention.

- **`phys1_put-fast.oncpu.folded`:** `13,204,204,191` samples, `4,243` distinct stacks
  - Self top frames: `13.05%` `[libc.so.6]`, `4.70%` `md5_compress`, `2.55%` `_raw_spin_unlock_irqrestore`, `1.83%` `malloc`, `1.25%` `cfree`, `1.14%` `core::fmt::write`, `1.05%` `rwsem_spin_on_owner`, `0.98%` `finish_task_switch.isra.0`, `0.89%` `pad_integral`, `0.85%` `fmt`, `0.81%` `__rust_no_alloc_shim_is_unstable_v2`, `0.74%` `__rust_dealloc`, `0.73%` `estimated_capacity`, `0.58%` `format_inner`, `0.54%` `__rust_alloc`, `0.48%` `realloc`.
  - Inclusive frames: `61.89%` `handle_s3_request`, `41.79%` `ops::execute`, `37.58%` `put_object`, `21.80%` `hyper::proto::h1::io::Buffered`, `10.48%` `decode_aws_chunked_checked`, `10.09%` `store_payload_with`, `9.92%` `ops::authenticate`, `9.25%` `auth::authenticate_with`, `8.32%` `ChunkedDecoder::end_chunk`, `5.41%` `compute_sigv4_signature`.
  - Heaviest stacks: `7.10%` `write_needle_with_attrs -> write_all_at -> __x64_sys_pwrite64`, `4.67%` `md5_compress`, `3.49%` `__x64_sys_writev`, `2.57%` `tcp_recvmsg`.

- **`phys1_put-fast.offcpu.folded`:** `14,460,742` samples (microseconds), `786` distinct stacks
  - Inclusive / heaviest: `63.14%` (heaviest `62.24%` `clock_nanosleep` background flusher thread), `18.59%` `futex_wait` (Tokio `park_condvar` `15.90%`), `14.35%` `epoll_wait`, `0.90%` `fdatasync` / `sync_files`, `0.04%` `RwLock` (lock waits under 1%).

- **`phys1_put-group.oncpu.folded`:** `11,492,492,481` samples, `4,496` distinct stacks
  - Self top frames: `11.57%` `[libc.so.6]`, `8.27%` `finish_task_switch.isra.0`, `7.12%` `_raw_spin_unlock_irqrestore`, `2.86%` `md5_compress`, `1.77%` `handle_softirqs`, `1.52%` `malloc`, `1.31%` `cfree`, `0.93%` `syscall`, `0.84%` `core::fmt::write`, `0.71%` `pad_integral`, `0.51%` `__rust_no_alloc_shim_is_unstable_v2`, `0.47%` `estimated_capacity`, `0.42%` `fmt`, `0.42%` `__rust_alloc`, `0.41%` `__rust_dealloc`, `0.34%` `format_inner`, `0.34%` `realloc`.
  - Inclusive frames: `53.72%` `handle_s3_request`, `37.44%` `ops::execute`, `34.78%` `put_object`, `15.73%` `drop<VolumeManager>`, `14.97%` `BlockingTask<make_durable>`, `12.02%` `__x64_sys_futex`, `8.56%` `decode_aws_chunked_checked`, `8.14%` `ops::authenticate`, `8.12%` `store_payload_with`.
  - Heaviest stacks: `5.39%` `write_needle_with_attrs -> __x64_sys_pwrite64`, `5.30%` `__x64_sys_futex -> futex_wait`, `3.67%` `sync_files -> fdatasync`, `2.82%` `md5_compress`, `1.82%` `drop<Arc<VolumeManager>> -> futex_wake`, `1.67%` `make_durable -> spawn_blocking -> futex_wake`, `1.41%` `SigV4KeyCache::get_or_derive`.

- **`phys1_put-group.offcpu.folded`:** `615,429,470` samples (microseconds), `7,905` distinct stacks
  - Inclusive: `97.20%` `__x64_sys_futex`, `21.64%` `VolumeManager::make_durable`, `1.28%` `sync_files -> fdatasync`, `0.05%` `Condvar::wait_until_internal`.
  - Heaviest stacks: `76.56%` `tokio::runtime::blocking::pool::Inner::run -> futex_wait` (idle blocking-pool threads), `20.36%` `VolumeManager::make_durable -> futex_wait` (writers waiting for group commit), `0.69%` + `0.59%` `make_durable -> sync_files -> fdatasync`.

---

## 4. Verdict & Follow-Up Priorities (#322 Option A)

1. **Park single-disk partitioned store (Option A):** No throughput win on one disk across 4 KiB / 1 MiB and 1–4 physical cores; per-disk partitions remain deferred to multi-disk JBOD (#27).
2. **Ranked real bottlenecks established by profiles:**
   1. **Async group commit:** Eliminate per-waiter `spawn_blocking` + broadcast condvar wake-up (~15% CPU in `finish_task_switch` / `_raw_spin_unlock_irqrestore` / `futex_wake` in default `group` mode).
   2. **Per-request heap allocations & formatting:** ~6–8% of PUT and GET CPU (`malloc`/`cfree`/`Vec::reserve`/`core::fmt::write`/`format_inner`).
   3. **Cheaper MD5 (#490):** `md5_compress` is ~3–5% of PUT CPU.
   4. **Benchmark tooling (`warp`):** Replace the Python load generator in core scaling runs because 4 Python client processes cap around ~19.5k GET/s while AwanFS reaches `31,003` GET/s on 4 physical cores under `warp`.
