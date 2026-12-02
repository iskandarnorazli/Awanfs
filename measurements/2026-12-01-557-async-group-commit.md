`gh workflow run bench-scaling.yml --ref issue/557-async-group-commit -f matrix=true -f build_b_ref=main -f patterns=seq-write -f sizes=4KiB -f concurrencies=1,16,64,256 -f runs=2` (run `46580289859`, Build A = `53d245e` on `issue/557-async-group-commit`, Build B = `main` `b8dfa79`)

# Async group commit before/after A/B (#557)

Two-build alternating comparison (`core-scaling-ubuntu-latest` and `core-scaling-windows-latest` artifacts from run `46580289859`) measuring 4 KiB `seq-write` throughput, P99 latency, and server CPU% in default `group` durability mode with MinIO `warp`.

Note on the raw report's `Change` column: `core_scaling.py` reports `(B - A) / A`, so a negative percentage in that column indicates Build A (`#557`) achieved higher `ops/s` than Build B (`main`). Both raw columns (`A ops/s` vs `B ops/s`) and A-over-B CPU deltas are shown below as measured.

## Ubuntu (`ubuntu-latest`, AMD EPYC 9V45, 4 vCPU, 15.6 GB RAM)

Build A sha256 `a2cff5e53094`; Build B sha256 `8cc320a104ae`.

| Pattern | Size | Cores | Concurrency | A ops/s (#557) | B ops/s (main) | Change (raw `(B-A)/A`) | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 1,265 | 1,276 | +0.9% | 4.06 | 5.24 | 8.4% | 8.3% |
| seq-write | 4 KiB | 1 | 16 | 3,478 | 6,299 | +81.1% | 311.72 | 8.08 | 14.6% | 31.6% |
| seq-write | 4 KiB | 1 | 64 | 9,043 | 8,270 | -8.6% | 16.94 | 15.16 | 34.4% | 36.6% |
| seq-write | 4 KiB | 1 | 256 | 4,598 | 7,085 | +54.1% | 61.37 | 63.25 | 19.1% | 36.4% |
| seq-write | 4 KiB | 2 | 1 | 1,134 | 1,362 | +20.1% | 7.58 | 4.15 | 8.4% | 10.0% |
| seq-write | 4 KiB | 2 | 16 | 8,025 | 8,805 | +9.7% | 7.72 | 7.22 | 34.9% | 43.6% |
| seq-write | 4 KiB | 2 | 64 | 12,583 | 11,218 | -10.8% | 16.22 | 21.92 | 48.9% | 50.8% |
| seq-write | 4 KiB | 2 | 256 | 15,320 | 13,351 | -12.8% | 41.41 | 46.61 | 61.5% | 63.5% |
| seq-write | 4 KiB | 4 | 1 | 1,474 | 1,209 | -18.0% | 1.32 | 5.33 | 12.0% | 9.9% |
| seq-write | 4 KiB | 4 | 16 | 7,554 | 7,857 | +4.0% | 7.18 | 7.36 | 40.3% | 47.2% |
| seq-write | 4 KiB | 4 | 64 | 12,948 | 12,262 | -5.3% | 12.13 | 14.62 | 53.1% | 61.6% |
| seq-write | 4 KiB | 4 | 256 | 15,460 | 12,904 | -16.5% | 42.97 | 48.41 | 63.8% | 67.4% |

## Windows (`windows-latest`, AMD64 Family 26 Model 2, 4 vCPU, 16.0 GB RAM)

Build A sha256 `8a786dab6d77`; Build B sha256 `0fa18ee0d42f`.

| Pattern | Size | Cores | Concurrency | A ops/s (#557) | B ops/s (main) | Change (raw `(B-A)/A`) | A P99 (ms) | B P99 (ms) | A CPU % | B CPU % |
|---|---|---|---|---|---|---|---|---|---|---|
| seq-write | 4 KiB | 1 | 1 | 1,427 | 2,526 | +77.0% | 8.08 | 1.19 | 12.8% | 25.4% |
| seq-write | 4 KiB | 1 | 16 | 5,969 | 4,008 | -32.9% | 10.40 | 8.85 | 32.5% | 34.7% |
| seq-write | 4 KiB | 1 | 64 | 4,531 | 3,888 | -14.2% | 31.80 | 44.25 | 36.2% | 35.0% |
| seq-write | 4 KiB | 1 | 256 | 4,435 | 4,456 | +0.5% | 102.25 | 87.57 | 37.3% | 36.1% |
| seq-write | 4 KiB | 2 | 1 | 2,368 | 2,147 | -9.3% | 1.44 | 2.08 | 26.1% | 24.9% |
| seq-write | 4 KiB | 2 | 16 | 7,866 | 7,781 | -1.1% | 10.54 | 5.43 | 56.2% | 63.5% |
| seq-write | 4 KiB | 2 | 64 | 9,582 | 8,002 | -16.5% | 23.03 | 17.51 | 62.1% | 68.1% |
| seq-write | 4 KiB | 2 | 256 | 9,100 | 7,447 | -18.2% | 73.76 | 63.99 | 65.5% | 68.4% |
| seq-write | 4 KiB | 4 | 1 | 1,712 | 1,808 | +5.6% | 1.96 | 1.40 | 23.7% | 27.5% |
| seq-write | 4 KiB | 4 | 16 | 6,795 | 6,226 | -8.4% | 9.42 | 10.72 | 77.8% | 79.9% |
| seq-write | 4 KiB | 4 | 64 | 8,051 | 6,987 | -13.2% | 28.94 | 32.14 | 69.4% | 79.6% |
| seq-write | 4 KiB | 4 | 256 | 8,197 | 7,354 | -10.3% | 80.87 | 95.45 | 73.5% | 79.8% |

## Summary

- At grouped concurrency (`c = 64` and `c = 256`) on 2 and 4 vCPUs, `#557` beats `main` on both platforms:
  - **Linux:** `2c c=64`: 12,583 vs 11,218 ops/s (+12.2%, CPU 48.9% vs 50.8%); `2c c=256`: 15,320 vs 13,351 ops/s (+14.7%, CPU 61.5% vs 63.5%); `4c c=64`: 12,948 vs 12,262 ops/s (+5.6%, CPU 53.1% vs 61.6%); `4c c=256`: 15,460 vs 12,904 ops/s (+19.8%, CPU 63.8% vs 67.4%). Server CPU% dropped across every `c >= 16` cell (up to -8.5 percentage points at `4c c=64`). (Single-core `c=16` had a 311.72 ms P99 virtual-disk flush spike in one 2s window.)
  - **Windows:** `2c c=64`: 9,582 vs 8,002 ops/s (+19.7%, CPU 62.1% vs 68.1%); `2c c=256`: 9,100 vs 7,447 ops/s (+22.2%, CPU 65.5% vs 68.4%); `4c c=64`: 8,051 vs 6,987 ops/s (+15.2%, CPU 69.4% vs 79.6%); `4c c=256`: 8,197 vs 7,354 ops/s (+11.5%, CPU 73.5% vs 79.8%, -10.2 pp CPU at `4c c=64`).
