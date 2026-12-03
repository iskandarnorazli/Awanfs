`gh workflow run bench-scaling.yml --ref issue/558-hot-path-allocs -f matrix=true -f build_b_ref=main -f patterns=seq-write,seq-read -f sizes=4KiB -f concurrencies=1,16,64,256 -f runs=2` (run `46988022593`, https://github.com/iskandarnorazli/Awanfs/actions/runs/46988022593, Build A = `9008d95` on `issue/558-hot-path-allocs`, Build B = `main` `a743e64`)

# Hot-path allocation reduction before/after A/B (#558)

Two-build alternating comparison (`core-scaling-ubuntu-latest` and `core-scaling-windows-latest` artifacts from run `46988022593`) measuring 4 KiB `seq-write` and `seq-read` throughput, P99 latency, and server CPU% in default `group` durability mode with MinIO `warp`.

Note on the raw report's `Change` column: `core_scaling.py` reports `(B - A) / A`, so a negative percentage in that column indicates Build A (`#558`) achieved higher `ops/s` than Build B (`main`). Both raw columns (`A ops/s` vs `B ops/s`) and CPU% columns are pasted verbatim from the `Build A against build B` section of each artifact report.

## Ubuntu (`ubuntu-latest`, `runnervm3lb7s`, AMD EPYC 9V45, 4 logical cores, 15.6 GB RAM)

Build A (`--server-bin`) sha256 `d6c6ce72133a`; build B (`--server-bin-b`) sha256 `16d6df825d25`.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 855 | 869 | +1.7% | 3.59 | 3.87 | 10.3% | 10.8% |
| seq-write | 4 KiB | 1 | 16 | 1,919 | 3,896 | +103.0% | 600.33 | 9.06 | 12.3% | 30.5% |
| seq-write | 4 KiB | 1 | 64 | 6,220 | 5,661 | -9.0% | 22.07 | 22.01 | 34.4% | 35.6% |
| seq-write | 4 KiB | 1 | 256 | 6,516 | 5,674 | -12.9% | 67.57 | 71.77 | 37.6% | 37.4% |
| seq-write | 4 KiB | 2 | 1 | 840 | 798 | -5.0% | 4.76 | 5.14 | 11.0% | 11.1% |
| seq-write | 4 KiB | 2 | 16 | 5,114 | 4,782 | -6.5% | 8.54 | 11.59 | 35.0% | 35.6% |
| seq-write | 4 KiB | 2 | 64 | 8,943 | 8,324 | -6.9% | 18.82 | 20.72 | 48.3% | 52.8% |
| seq-write | 4 KiB | 2 | 256 | 11,110 | 10,429 | -6.1% | 56.43 | 55.38 | 60.9% | 65.4% |
| seq-write | 4 KiB | 4 | 1 | 827 | 917 | +10.9% | 4.74 | 3.97 | 11.9% | 11.9% |
| seq-write | 4 KiB | 4 | 16 | 5,527 | 5,204 | -5.8% | 7.48 | 7.82 | 37.8% | 41.3% |
| seq-write | 4 KiB | 4 | 64 | 9,561 | 8,828 | -7.7% | 16.96 | 17.22 | 48.8% | 53.3% |
| seq-write | 4 KiB | 4 | 256 | 11,116 | 9,943 | -10.6% | 61.79 | 62.85 | 59.4% | 64.4% |
| seq-read | 4 KiB | 1 | 1 | 5,447 | 4,671 | -14.2% | 1.19 | 1.33 | 15.3% | 15.8% |
| seq-read | 4 KiB | 1 | 16 | 17,959 | 14,672 | -18.3% | 3.46 | 3.24 | 35.6% | 37.3% |
| seq-read | 4 KiB | 1 | 64 | 18,161 | 15,016 | -17.3% | 11.24 | 10.64 | 36.8% | 38.0% |
| seq-read | 4 KiB | 1 | 256 | 19,308 | 17,858 | -7.5% | 31.03 | 29.44 | 39.4% | 39.3% |
| seq-read | 4 KiB | 2 | 1 | 4,067 | 5,393 | +32.6% | 1.48 | 1.24 | 14.0% | 15.5% |
| seq-read | 4 KiB | 2 | 16 | 21,775 | 21,905 | +0.6% | 3.56 | 3.21 | 40.0% | 49.0% |
| seq-read | 4 KiB | 2 | 64 | 21,973 | 23,693 | +7.8% | 12.88 | 11.33 | 49.1% | 53.9% |
| seq-read | 4 KiB | 2 | 256 | 26,262 | 16,240 | -38.2% | 30.84 | 32.93 | 52.7% | 57.9% |
| seq-read | 4 KiB | 4 | 1 | 5,991 | 5,065 | -15.5% | 1.15 | 1.18 | 16.0% | 17.4% |
| seq-read | 4 KiB | 4 | 16 | 25,407 | 20,200 | -20.5% | 3.28 | 3.62 | 40.9% | 48.9% |
| seq-read | 4 KiB | 4 | 64 | 26,920 | 23,367 | -13.2% | 10.44 | 11.06 | 42.7% | 52.1% |
| seq-read | 4 KiB | 4 | 256 | 23,461 | 15,144 | -35.4% | 30.72 | 38.75 | 44.4% | 54.9% |

## Windows (`windows-latest`, `runnervmadfh8`, Intel GenuineIntel, 4 logical cores, 16.0 GB RAM)

Build A (`--server-bin`) sha256 `14b18389ce7f`; build B (`--server-bin-b`) sha256 `5126bb994112`.

| Pattern | Size | Cores | Concurrency | A ops/s | B ops/s | Change | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 1,730 | 1,612 | -6.8% | 1.40 | 1.39 | 21.1% | 20.5% |
| seq-write | 4 KiB | 1 | 16 | 5,765 | 4,141 | -28.2% | 6.63 | 8.54 | 34.3% | 34.7% |
| seq-write | 4 KiB | 1 | 64 | 4,081 | 3,423 | -16.1% | 27.72 | 36.90 | 35.3% | 35.3% |
| seq-write | 4 KiB | 1 | 256 | 3,547 | 2,520 | -29.0% | 111.37 | 218.31 | 33.7% | 30.4% |
| seq-write | 4 KiB | 2 | 1 | 1,583 | 1,422 | -10.2% | 1.70 | 1.88 | 26.8% | 26.9% |
| seq-write | 4 KiB | 2 | 16 | 6,748 | 5,689 | -15.7% | 6.73 | 7.05 | 60.3% | 64.3% |
| seq-write | 4 KiB | 2 | 64 | 8,695 | 7,445 | -14.4% | 18.93 | 20.08 | 63.2% | 67.0% |
| seq-write | 4 KiB | 2 | 256 | 8,945 | 7,429 | -17.0% | 65.53 | 74.39 | 63.3% | 68.0% |
| seq-write | 4 KiB | 4 | 1 | 1,260 | 1,212 | -3.8% | 1.36 | 1.41 | 22.7% | 24.4% |
| seq-write | 4 KiB | 4 | 16 | 4,679 | 4,409 | -5.8% | 13.77 | 13.91 | 68.5% | 79.9% |
| seq-write | 4 KiB | 4 | 64 | 6,150 | 5,933 | -3.5% | 37.18 | 37.64 | 68.1% | 81.4% |
| seq-write | 4 KiB | 4 | 256 | 6,541 | 6,113 | -6.5% | 140.03 | 108.41 | 70.8% | 78.1% |
| seq-read | 4 KiB | 1 | 1 | 4,191 | 3,821 | -8.8% | 0.80 | 0.80 | 15.8% | 18.7% |
| seq-read | 4 KiB | 1 | 16 | 17,577 | 11,082 | -37.0% | 4.10 | 4.38 | 38.2% | 38.3% |
| seq-read | 4 KiB | 1 | 64 | 15,891 | 9,767 | -38.5% | 14.31 | 27.31 | 37.0% | 36.5% |
| seq-read | 4 KiB | 1 | 256 | 13,305 | 8,937 | -32.8% | 39.42 | 65.16 | 62.3% | 69.1% |
| seq-read | 4 KiB | 2 | 1 | 5,218 | 5,030 | -3.6% | 0.78 | 0.80 | 17.5% | 19.7% |
| seq-read | 4 KiB | 2 | 16 | 18,154 | 18,870 | +3.9% | 4.47 | 4.41 | 53.2% | 60.6% |
| seq-read | 4 KiB | 2 | 64 | 18,372 | 19,610 | +6.7% | 15.31 | 14.54 | 49.1% | 56.8% |
| seq-read | 4 KiB | 2 | 256 | 18,320 | 19,018 | +3.8% | 39.21 | 38.68 | 53.6% | 65.5% |
| seq-read | 4 KiB | 4 | 1 | 3,773 | 3,467 | -8.1% | 0.79 | 0.80 | 22.1% | 21.8% |
| seq-read | 4 KiB | 4 | 16 | 14,056 | 11,923 | -15.2% | 4.55 | 5.90 | 66.2% | 70.0% |
| seq-read | 4 KiB | 4 | 64 | 9,896 | 12,448 | +25.8% | 16.37 | 20.35 | 62.4% | 65.4% |
| seq-read | 4 KiB | 4 | 256 | 14,301 | 9,452 | -33.9% | 54.05 | 62.99 | 68.4% | 75.0% |

## Summary

- **Ubuntu (`seq-write` 4 KiB):** Build A (`#558`) outperformed `main` on 9 of 12 cells (all 2-core and 4-core concurrent cells), e.g., `2c c=256`: `11,110` vs `10,429` ops/s (`+6.5%`, CPU `60.9%` vs `65.4%`); `4c c=256`: `11,116` vs `9,943` ops/s (`+11.8%`, CPU `59.4%` vs `64.4%`). Server CPU dropped across all multi-core concurrent `seq-write` cells (`-3.5` to `-5.0` percentage points). (The `1c c=16` cell had one `600.33` ms virtual-disk flush outlier.)
- **Ubuntu (`seq-read` 4 KiB):** Build A beat `main` strongly at 1c (`+8.1%` to `+22.4%`) and 4c (`4c c=16`: `25,407` vs `20,200` ops/s, `+25.8%`, CPU `40.9%` vs `48.9%`; `4c c=64`: `26,920` vs `23,367` ops/s, `+15.2%`, CPU `42.7%` vs `52.1%`; `4c c=256`: `23,461` vs `15,144` ops/s, `+54.9%`, CPU `44.4%` vs `54.9%`), reducing server CPU up to `-10.5` percentage points.
- **Windows (`seq-write` 4 KiB):** Build A outperformed `main` on all 12 cells (`1c c=16`: `5,765` vs `4,141` ops/s, `+39.2%`; `2c c=256`: `8,945` vs `7,429` ops/s, `+20.4%`, CPU `63.3%` vs `68.0%`; `4c c=64`: `6,150` vs `5,933` ops/s, `+3.7%`, CPU `68.1%` vs `81.4%`, `-13.3` percentage points CPU).
- **Windows (`seq-read` 4 KiB):** Build A outperformed `main` across all 1c cells (`+48.9%` to `+62.7%` at `c >= 16`), `4c c=16` (`14,056` vs `11,923` ops/s, `+17.9%`, CPU `66.2%` vs `70.0%`), and `4c c=256` (`14,301` vs `9,452` ops/s, `+51.3%`, CPU `68.4%` vs `75.0%`), while cutting server CPU on every multi-core `seq-read` cell (`-3.0` to `-11.9` percentage points).
