Command: `python3 benchmarks/multistore_bench.py --merge-inputs run_47752826217/multistore-s3.json run_47752830982/multistore-s3.json --output measurements/multistore-s3-extended.md --json-out measurements/multistore-s3-extended.json` (run 47752826217,47752830982)

# Multi-Store S3 Benchmark: AwanFS, MinIO, RustFS, Garage, SeaweedFS, HS5, VersityGW (2026-12-07T06:18:29Z)

- **Machine:** runnervm5g69j (Linux-7.0.0-1020-azure-x86_64-with-glibc2.43, 4 logical cores, 15.6 GB RAM, CPU: AMD EPYC 9V74 80-Core Processor)
- **Matrix:** `ops = PUT, GET, Mixed, Range GET`, `sizes = 4KiB, 16KiB, 64KiB, 1MiB, 16MiB, 64MiB, 256MiB`, `cores = 1, 2, 4`, `concurrencies = 1, 8, 16, 32, 64`
- **Protocol & Aggregation:** driver = `warp`, 2 alternating runs per cell (median reported), base phase = 2.0s (scaled up for >=16 MiB), seed = `42`, defaults-only per `AGENTS.md`.
- **Cells:** 1512/1638 measured, 126 unmeasured.
- **Run IDs:** 47752826217, 47752830982
- **Source Commands:** `python3 benchmarks/multistore_bench.py --merge-inputs bench-in/multistore-s3-core-1/multistore-core-1.json bench-in/multistore-s3-core-2/multistore-core-2.json bench-in/multistore-s3-core-4/multistore-core-4.json --run-id 47752826217 --output bench-out/multistore-s3.md --json-out bench-out/multistore-s3.json`; `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops PUT,GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB,64MiB,256MiB --concurrencies 8,32 --cores 1 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47752826217 --output bench-out/multistore-core-1.md --json-out bench-out/multistore-core-1.json`; `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops PUT,GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB,64MiB,256MiB --concurrencies 8,32 --cores 2 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47752826217 --output bench-out/multistore-core-2.md --json-out bench-out/multistore-core-2.json`; `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops PUT,GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB,64MiB,256MiB --concurrencies 8,32 --cores 4 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47752826217 --output bench-out/multistore-core-4.md --json-out bench-out/multistore-core-4.json`; `python3 benchmarks/multistore_bench.py --merge-inputs bench-in/multistore-s3-core-1/multistore-core-1.json bench-in/multistore-s3-core-2/multistore-core-2.json bench-in/multistore-s3-core-4/multistore-core-4.json --run-id 47752830982 --output bench-out/multistore-s3.md --json-out bench-out/multistore-s3.json`; `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops MIXED,RANGE_GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB --concurrencies 1,8,16,32,64 --cores 1 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47752830982 --output bench-out/multistore-core-1.md --json-out bench-out/multistore-core-1.json`; `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops MIXED,RANGE_GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB --concurrencies 1,8,16,32,64 --cores 2 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47752830982 --output bench-out/multistore-core-2.md --json-out bench-out/multistore-core-2.json`; `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops MIXED,RANGE_GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB --concurrencies 1,8,16,32,64 --cores 4 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47752830982 --output bench-out/multistore-core-4.md --json-out bench-out/multistore-core-4.json`

## Store Defaults & Durability

| Store | Version | Documented Default | PUT waits for sync? | Notes |
|---|---|---|---|---|
| AwanFS | main (repo release build) | --durability=group (group commit, #29) | Yes | Concurrent PUTs share one fsync before 200 OK. |
| MinIO | RELEASE.2025-09-07T16-13-09Z | fdatasync_unsupported.go (no-op on Windows) | No (for > 4 KiB) | Only files <= 4 KiB open write-through on Windows; 64 KiB and 1 MiB PUTs do not wait for disk sync. |
| RustFS | 1.0.5 | release defaults (durable) | Yes | Measured on Linux (measurements/2026-11-21-durability-probe.md, #334): 3.09 sync calls/PUT (618 syncs / 200 PUTs). |
| Garage | v2.5.0 | metadata_fsync = false, data_fsync = false (LMDB) | No | Default single-node config skips fsync on metadata and data blocks (cluster mode relies on replication); client uses AWS SigV4 (UNSIGNED-PAYLOAD). |
| SeaweedFS | 4.54 | weed mini (filer.conf fsync unset / false) | No | Default storage rule skips fsync on volume .dat/.idx and filer metadata unless fsync = true is configured. |
| HS5 | 1.5.0 | hs5 run (default commit, no --manual-commit, no --wal-mode) | Yes | Syncs data0 and index.lmdb before answering, batching commits up to 10 ms; Linux binaries only. |
| VersityGW | v1.11.0 | versitygw posix (default --fsync=false) | No | POSIX filesystem gateway; --fsync is off by default so PUTs write to page cache without fsync. |

## Wins & Unfavorable Rows

- **Unfavorable comparisons (competitor ops/s > AwanFS ops/s):** 141

### Unfavorable Rows (AwanFS < Competitor)

| Op | Size | Cores | Concurrency | AwanFS ops/s | AwanFS MiB/s | Competitor | Competitor ops/s | Competitor MiB/s | Competitor / AwanFS | Competitor syncs PUT? |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---|
| GET | 4KiB | 2 | 32 | 13,301 | 51.96 | HS5 | 13,727 | 53.62 | 1.03x | Yes |
| GET | 16KiB | 2 | 32 | 12,954 | 202 | HS5 | 13,305 | 208 | 1.03x | Yes |
| GET | 64KiB | 2 | 32 | 10,847 | 678 | HS5 | 11,136 | 696 | 1.03x | Yes |
| GET | 1MiB | 1 | 8 | 2,818 | 2,818 | VersityGW | 2,863 | 2,863 | 1.02x | No |
| GET | 1MiB | 1 | 32 | 2,816 | 2,816 | VersityGW | 3,165 | 3,165 | 1.12x | No |
| GET | 16MiB | 1 | 8 | 149 | 2,388 | VersityGW | 364 | 5,822 | 2.44x | No |
| GET | 16MiB | 1 | 32 | 143 | 2,285 | VersityGW | 374 | 5,985 | 2.62x | No |
| GET | 16MiB | 2 | 32 | 174 | 2,788 | MinIO | 216 | 3,463 | 1.24x | No |
| GET | 16MiB | 2 | 32 | 174 | 2,788 | VersityGW | 180 | 2,880 | 1.03x | No |
| GET | 16MiB | 2 | 32 | 174 | 2,788 | HS5 | 175 | 2,808 | 1.01x | Yes |
| GET | 16MiB | 4 | 8 | 208 | 3,335 | VersityGW | 377 | 6,031 | 1.81x | No |
| GET | 16MiB | 4 | 8 | 208 | 3,335 | MinIO | 261 | 4,178 | 1.25x | No |
| GET | 16MiB | 4 | 32 | 273 | 4,368 | VersityGW | 393 | 6,287 | 1.44x | No |
| GET | 64MiB | 1 | 8 | 47.94 | 3,068 | VersityGW | 94.24 | 6,031 | 1.97x | No |
| GET | 64MiB | 1 | 32 | 46.54 | 2,979 | VersityGW | 93.22 | 5,966 | 2.00x | No |
| GET | 64MiB | 4 | 8 | 80.45 | 5,149 | VersityGW | 108 | 6,909 | 1.34x | No |
| GET | 64MiB | 4 | 32 | 73.70 | 4,717 | VersityGW | 107 | 6,823 | 1.45x | No |
| GET | 256MiB | 1 | 8 | 12.20 | 3,124 | VersityGW | 23.24 | 5,950 | 1.90x | No |
| GET | 256MiB | 4 | 8 | 20.01 | 5,121 | VersityGW | 28.26 | 7,234 | 1.41x | No |
| Mixed | 4KiB | 1 | 1 | 1,627 | 6.36 | VersityGW | 2,106 | 8.23 | 1.29x | No |
| Mixed | 4KiB | 1 | 1 | 1,627 | 6.36 | SeaweedFS | 1,749 | 6.83 | 1.07x | No |
| Mixed | 4KiB | 1 | 16 | 5,898 | 23.04 | HS5 | 6,617 | 25.85 | 1.12x | Yes |
| Mixed | 16KiB | 1 | 1 | 1,675 | 26.17 | VersityGW | 2,034 | 31.77 | 1.21x | No |
| Mixed | 16KiB | 1 | 1 | 1,675 | 26.17 | HS5 | 1,813 | 28.32 | 1.08x | Yes |
| Mixed | 16KiB | 1 | 1 | 1,675 | 26.17 | SeaweedFS | 1,721 | 26.89 | 1.03x | No |
| Mixed | 16KiB | 1 | 16 | 4,490 | 70.16 | HS5 | 5,201 | 81.27 | 1.16x | Yes |
| Mixed | 16KiB | 2 | 1 | 3,777 | 59.02 | HS5 | 3,850 | 60.16 | 1.02x | Yes |
| Mixed | 64KiB | 1 | 1 | 1,892 | 118 | HS5 | 2,033 | 127 | 1.07x | Yes |
| Mixed | 64KiB | 2 | 1 | 3,144 | 197 | HS5 | 3,378 | 211 | 1.07x | Yes |
| Mixed | 1MiB | 1 | 1 | 425 | 425 | VersityGW | 637 | 637 | 1.50x | No |
| Mixed | 1MiB | 1 | 8 | 561 | 561 | VersityGW | 1,072 | 1,072 | 1.91x | No |
| Mixed | 1MiB | 1 | 8 | 561 | 561 | HS5 | 743 | 743 | 1.33x | Yes |
| Mixed | 1MiB | 1 | 16 | 641 | 641 | VersityGW | 1,074 | 1,074 | 1.68x | No |
| Mixed | 1MiB | 1 | 32 | 643 | 643 | VersityGW | 1,062 | 1,062 | 1.65x | No |
| Mixed | 1MiB | 1 | 32 | 643 | 643 | HS5 | 643 | 643 | 1.00x | Yes |
| Mixed | 1MiB | 1 | 64 | 822 | 822 | VersityGW | 1,031 | 1,031 | 1.26x | No |
| Mixed | 1MiB | 2 | 1 | 651 | 651 | HS5 | 836 | 836 | 1.28x | Yes |
| Mixed | 1MiB | 2 | 1 | 651 | 651 | VersityGW | 714 | 714 | 1.10x | No |
| Mixed | 1MiB | 2 | 8 | 957 | 957 | VersityGW | 1,863 | 1,863 | 1.95x | No |
| Mixed | 1MiB | 2 | 8 | 957 | 957 | HS5 | 964 | 964 | 1.01x | Yes |
| Mixed | 1MiB | 2 | 16 | 969 | 969 | VersityGW | 2,059 | 2,059 | 2.12x | No |
| Mixed | 1MiB | 2 | 32 | 990 | 990 | VersityGW | 2,166 | 2,166 | 2.19x | No |
| Mixed | 1MiB | 2 | 64 | 987 | 987 | VersityGW | 2,373 | 2,373 | 2.40x | No |
| Mixed | 1MiB | 4 | 1 | 692 | 692 | HS5 | 932 | 932 | 1.35x | Yes |
| Mixed | 1MiB | 4 | 1 | 692 | 692 | VersityGW | 743 | 743 | 1.07x | No |
| Mixed | 1MiB | 4 | 8 | 1,611 | 1,611 | VersityGW | 1,952 | 1,952 | 1.21x | No |
| Mixed | 1MiB | 4 | 16 | 1,569 | 1,569 | VersityGW | 2,058 | 2,058 | 1.31x | No |
| Mixed | 1MiB | 4 | 16 | 1,569 | 1,569 | HS5 | 1,726 | 1,726 | 1.10x | Yes |
| Mixed | 1MiB | 4 | 32 | 1,751 | 1,751 | VersityGW | 2,093 | 2,093 | 1.20x | No |
| Mixed | 1MiB | 4 | 64 | 1,521 | 1,521 | VersityGW | 2,101 | 2,101 | 1.38x | No |
| Mixed | 16MiB | 1 | 1 | 29.31 | 469 | VersityGW | 62.18 | 995 | 2.12x | No |
| Mixed | 16MiB | 1 | 1 | 29.31 | 469 | HS5 | 32.52 | 520 | 1.11x | Yes |
| Mixed | 16MiB | 1 | 1 | 29.31 | 469 | SeaweedFS | 30.56 | 489 | 1.04x | No |
| Mixed | 16MiB | 2 | 1 | 33.36 | 534 | VersityGW | 70.85 | 1,134 | 2.12x | No |
| Mixed | 16MiB | 2 | 1 | 33.36 | 534 | SeaweedFS | 52.48 | 840 | 1.57x | No |
| Mixed | 16MiB | 2 | 1 | 33.36 | 534 | HS5 | 47.99 | 768 | 1.44x | Yes |
| Mixed | 16MiB | 4 | 1 | 77.18 | 1,235 | HS5 | 85.66 | 1,371 | 1.11x | Yes |
| PUT | 4KiB | 4 | 8 | 2,839 | 11.09 | VersityGW | 4,186 | 16.35 | 1.47x | No |
| PUT | 4KiB | 4 | 8 | 2,839 | 11.09 | SeaweedFS | 3,363 | 13.14 | 1.18x | No |
| PUT | 4KiB | 4 | 8 | 2,839 | 11.09 | HS5 | 2,995 | 11.70 | 1.06x | Yes |
| PUT | 16KiB | 4 | 8 | 2,997 | 46.82 | HS5 | 3,298 | 51.53 | 1.10x | Yes |
| PUT | 16KiB | 4 | 8 | 2,997 | 46.82 | SeaweedFS | 3,086 | 48.21 | 1.03x | No |
| PUT | 16KiB | 4 | 8 | 2,997 | 46.82 | VersityGW | 3,079 | 48.11 | 1.03x | No |
| PUT | 16KiB | 4 | 32 | 3,141 | 49.07 | VersityGW | 4,050 | 63.29 | 1.29x | No |
| PUT | 16KiB | 4 | 32 | 3,141 | 49.07 | SeaweedFS | 3,473 | 54.27 | 1.11x | No |
| PUT | 64KiB | 2 | 8 | 2,380 | 149 | VersityGW | 2,548 | 159 | 1.07x | No |
| PUT | 64KiB | 4 | 8 | 1,126 | 70.37 | VersityGW | 2,865 | 179 | 2.54x | No |
| PUT | 64KiB | 4 | 8 | 1,126 | 70.37 | HS5 | 2,417 | 151 | 2.15x | Yes |
| PUT | 64KiB | 4 | 8 | 1,126 | 70.37 | SeaweedFS | 2,168 | 136 | 1.93x | No |
| PUT | 64KiB | 4 | 8 | 1,126 | 70.37 | MinIO | 1,457 | 91.06 | 1.29x | No |
| PUT | 64KiB | 4 | 32 | 2,127 | 133 | VersityGW | 3,182 | 199 | 1.50x | No |
| PUT | 64KiB | 4 | 32 | 2,127 | 133 | HS5 | 2,650 | 166 | 1.25x | Yes |
| PUT | 64KiB | 4 | 32 | 2,127 | 133 | SeaweedFS | 2,412 | 151 | 1.13x | No |
| PUT | 1MiB | 1 | 8 | 182 | 182 | VersityGW | 289 | 289 | 1.59x | No |
| PUT | 1MiB | 1 | 32 | 150 | 150 | VersityGW | 288 | 288 | 1.92x | No |
| PUT | 1MiB | 1 | 32 | 150 | 150 | HS5 | 152 | 152 | 1.01x | Yes |
| PUT | 1MiB | 2 | 8 | 316 | 316 | VersityGW | 442 | 442 | 1.40x | No |
| PUT | 1MiB | 2 | 8 | 316 | 316 | HS5 | 429 | 429 | 1.36x | Yes |
| PUT | 1MiB | 2 | 8 | 316 | 316 | MinIO | 318 | 318 | 1.01x | No |
| PUT | 1MiB | 2 | 32 | 327 | 327 | HS5 | 429 | 429 | 1.31x | Yes |
| PUT | 1MiB | 2 | 32 | 327 | 327 | VersityGW | 422 | 422 | 1.29x | No |
| PUT | 1MiB | 4 | 8 | 179 | 179 | VersityGW | 675 | 675 | 3.77x | No |
| PUT | 1MiB | 4 | 8 | 179 | 179 | SeaweedFS | 279 | 279 | 1.56x | No |
| PUT | 1MiB | 4 | 8 | 179 | 179 | HS5 | 223 | 223 | 1.25x | Yes |
| PUT | 1MiB | 4 | 8 | 179 | 179 | Garage | 192 | 192 | 1.07x | No |
| PUT | 1MiB | 4 | 32 | 190 | 190 | VersityGW | 680 | 680 | 3.57x | No |
| PUT | 1MiB | 4 | 32 | 190 | 190 | SeaweedFS | 274 | 274 | 1.44x | No |
| PUT | 1MiB | 4 | 32 | 190 | 190 | HS5 | 211 | 211 | 1.11x | Yes |
| PUT | 1MiB | 4 | 32 | 190 | 190 | Garage | 210 | 210 | 1.11x | No |
| PUT | 1MiB | 4 | 32 | 190 | 190 | MinIO | 192 | 192 | 1.01x | No |
| PUT | 16MiB | 1 | 8 | 11.08 | 177 | VersityGW | 20.45 | 327 | 1.85x | No |
| PUT | 16MiB | 1 | 8 | 11.08 | 177 | HS5 | 11.14 | 178 | 1.01x | Yes |
| PUT | 16MiB | 1 | 8 | 11.08 | 177 | MinIO | 11.08 | 177 | 1.00x | No |
| PUT | 16MiB | 1 | 32 | 10.39 | 166 | VersityGW | 20.56 | 329 | 1.98x | No |
| PUT | 16MiB | 1 | 32 | 10.39 | 166 | MinIO | 10.77 | 172 | 1.04x | No |
| PUT | 16MiB | 2 | 8 | 25.95 | 415 | VersityGW | 30.00 | 480 | 1.16x | No |
| PUT | 16MiB | 2 | 32 | 24.37 | 390 | VersityGW | 30.35 | 486 | 1.25x | No |
| PUT | 16MiB | 4 | 8 | 14.23 | 228 | VersityGW | 49.20 | 787 | 3.46x | No |
| PUT | 16MiB | 4 | 8 | 14.23 | 228 | SeaweedFS | 18.02 | 288 | 1.27x | No |
| PUT | 16MiB | 4 | 8 | 14.23 | 228 | Garage | 15.22 | 244 | 1.07x | No |
| PUT | 16MiB | 4 | 32 | 14.08 | 225 | VersityGW | 30.95 | 495 | 2.20x | No |
| PUT | 16MiB | 4 | 32 | 14.08 | 225 | SeaweedFS | 19.01 | 304 | 1.35x | No |
| PUT | 16MiB | 4 | 32 | 14.08 | 225 | Garage | 14.94 | 239 | 1.06x | No |
| PUT | 64MiB | 1 | 8 | 2.74 | 175 | VersityGW | 4.55 | 291 | 1.66x | No |
| PUT | 64MiB | 1 | 32 | 2.50 | 160 | VersityGW | 2.86 | 183 | 1.14x | No |
| PUT | 64MiB | 1 | 32 | 2.50 | 160 | MinIO | 2.83 | 181 | 1.13x | No |
| PUT | 64MiB | 2 | 8 | 5.95 | 380 | VersityGW | 6.19 | 396 | 1.04x | No |
| PUT | 64MiB | 2 | 32 | 4.50 | 288 | MinIO | 5.16 | 330 | 1.15x | No |
| PUT | 64MiB | 2 | 32 | 4.50 | 288 | HS5 | 5.13 | 329 | 1.14x | Yes |
| PUT | 64MiB | 4 | 8 | 3.48 | 223 | VersityGW | 7.80 | 499 | 2.24x | No |
| PUT | 64MiB | 4 | 8 | 3.48 | 223 | SeaweedFS | 5.33 | 341 | 1.53x | No |
| PUT | 64MiB | 4 | 8 | 3.48 | 223 | Garage | 3.68 | 235 | 1.06x | No |
| PUT | 64MiB | 4 | 32 | 3.46 | 222 | Garage | 3.72 | 238 | 1.07x | No |
| PUT | 256MiB | 2 | 8 | 1.49 | 383 | HS5 | 1.50 | 384 | 1.00x | Yes |
| PUT | 256MiB | 4 | 8 | 0.87 | 224 | SeaweedFS | 1.28 | 329 | 1.47x | No |
| PUT | 256MiB | 4 | 8 | 0.87 | 224 | Garage | 0.94 | 241 | 1.08x | No |
| PUT | 256MiB | 4 | 8 | 0.87 | 224 | HS5 | 0.92 | 235 | 1.05x | Yes |
| Range GET | 4KiB | 2 | 8 | 10,855 | 42.40 | HS5 | 11,208 | 43.78 | 1.03x | Yes |
| Range GET | 4KiB | 2 | 16 | 10,724 | 41.89 | HS5 | 10,991 | 42.93 | 1.02x | Yes |
| Range GET | 4KiB | 2 | 32 | 10,578 | 41.32 | HS5 | 10,733 | 41.93 | 1.01x | Yes |
| Range GET | 4KiB | 2 | 64 | 9,972 | 38.95 | HS5 | 10,508 | 41.05 | 1.05x | Yes |
| Range GET | 16KiB | 2 | 8 | 10,773 | 42.08 | HS5 | 11,137 | 43.50 | 1.03x | Yes |
| Range GET | 16KiB | 2 | 16 | 10,581 | 41.33 | HS5 | 11,191 | 43.71 | 1.06x | Yes |
| Range GET | 16KiB | 2 | 32 | 10,197 | 39.83 | HS5 | 11,024 | 43.06 | 1.08x | Yes |
| Range GET | 16KiB | 2 | 64 | 9,937 | 38.82 | HS5 | 10,481 | 40.94 | 1.05x | Yes |
| Range GET | 64KiB | 2 | 8 | 10,772 | 42.08 | HS5 | 11,094 | 43.33 | 1.03x | Yes |
| Range GET | 64KiB | 2 | 16 | 10,575 | 41.31 | HS5 | 10,712 | 41.84 | 1.01x | Yes |
| Range GET | 64KiB | 2 | 16 | 10,575 | 41.31 | RustFS | 10,610 | 41.45 | 1.00x | Yes |
| Range GET | 64KiB | 2 | 32 | 10,383 | 40.56 | HS5 | 10,850 | 42.38 | 1.05x | Yes |
| Range GET | 64KiB | 2 | 64 | 10,076 | 39.36 | HS5 | 10,799 | 42.18 | 1.07x | Yes |
| Range GET | 1MiB | 2 | 8 | 10,894 | 42.55 | HS5 | 11,007 | 43.00 | 1.01x | Yes |
| Range GET | 1MiB | 2 | 32 | 10,415 | 40.68 | HS5 | 10,659 | 41.64 | 1.02x | Yes |
| Range GET | 1MiB | 2 | 64 | 9,942 | 38.84 | HS5 | 10,503 | 41.03 | 1.06x | Yes |
| Range GET | 16MiB | 2 | 8 | 10,809 | 42.22 | HS5 | 10,846 | 42.37 | 1.00x | Yes |
| Range GET | 16MiB | 2 | 16 | 10,595 | 41.39 | HS5 | 10,782 | 42.12 | 1.02x | Yes |
| Range GET | 16MiB | 2 | 32 | 10,301 | 40.24 | HS5 | 10,477 | 40.93 | 1.02x | Yes |
| Range GET | 16MiB | 2 | 64 | 9,996 | 39.05 | HS5 | 10,436 | 40.77 | 1.04x | Yes |
| Range GET | 16MiB | 4 | 8 | 7,067 | 27.61 | HS5 | 7,265 | 28.38 | 1.03x | Yes |
| Range GET | 16MiB | 4 | 16 | 7,041 | 27.50 | HS5 | 7,104 | 27.75 | 1.01x | Yes |
| Range GET | 16MiB | 4 | 32 | 6,953 | 27.16 | HS5 | 7,018 | 27.41 | 1.01x | Yes |
| Range GET | 16MiB | 4 | 64 | 6,799 | 26.56 | HS5 | 6,882 | 26.88 | 1.01x | Yes |

## All Cells

| Store | Op | Size | Cores | Concurrency | ops/s | MiB/s | P50 (ms) | P99 (ms) | CPU % | Status |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| AwanFS | PUT | 4KiB | 1 | 8 | 3,992 | 15.59 | 1.63 | 6.35 | 26.4% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 1 | 32 | 5,909 | 23.08 | 4.99 | 11.02 | 35.0% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 2 | 8 | 3,781 | 14.77 | 1.91 | 7.84 | 38.4% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 2 | 32 | 6,738 | 26.32 | 4.09 | 13.63 | 53.8% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 4 | 8 | 2,839 | 11.09 | 1.50 | 23.57 | 24.4% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 4 | 32 | 4,539 | 17.73 | 3.59 | 112.55 | 29.7% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 1 | 8 | 2,642 | 41.28 | 1.93 | 34.17 | 22.5% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 1 | 32 | 2,261 | 35.33 | 6.94 | 314.88 | 19.0% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 2 | 8 | 3,275 | 51.18 | 2.17 | 8.00 | 39.8% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 2 | 32 | 5,437 | 84.96 | 5.10 | 16.08 | 55.1% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 4 | 8 | 2,997 | 46.82 | 1.71 | 20.65 | 31.7% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 4 | 32 | 3,141 | 49.07 | 4.89 | 130.83 | 28.5% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 1 | 8 | 2,029 | 127 | 3.82 | 7.85 | 36.1% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 1 | 32 | 1,806 | 113 | 14.37 | 85.72 | 31.4% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 2 | 8 | 2,380 | 149 | 3.03 | 10.68 | 53.9% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 2 | 32 | 3,279 | 205 | 9.30 | 19.71 | 71.8% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 4 | 8 | 1,126 | 70.37 | 2.93 | 143.31 | 23.8% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 4 | 32 | 2,127 | 133 | 10.98 | 112.81 | 41.9% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 1 | 8 | 182 | 182 | 44.06 | 73.01 | 35.3% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 1 | 32 | 150 | 150 | 207.36 | 412.69 | 30.7% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 2 | 8 | 316 | 316 | 24.87 | 43.28 | 77.0% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 2 | 32 | 327 | 327 | 92.33 | 181.22 | 77.8% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 4 | 8 | 179 | 179 | 36.51 | 231.38 | 41.5% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 4 | 32 | 190 | 190 | 148.31 | 383.10 | 43.0% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 1 | 8 | 11.08 | 177 | 830.12 | 978.21 | 29.3% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 1 | 32 | 10.39 | 166 | 3197.09 | 3373.83 | 32.1% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 2 | 8 | 25.95 | 415 | 296.79 | 758.35 | 81.3% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 2 | 32 | 24.37 | 390 | 1398.97 | 2021.37 | 83.5% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 4 | 8 | 14.23 | 228 | 589.15 | 908.96 | 40.9% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 4 | 32 | 14.08 | 225 | 2429.95 | 3140.92 | 48.9% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 1 | 8 | 2.74 | 175 | 3131.32 | 3459.58 | 36.3% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 1 | 32 | 2.50 | 160 | 12884.93 | 12889.05 | 39.1% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 2 | 8 | 5.95 | 380 | 1411.71 | 1765.46 | 87.3% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 2 | 32 | 4.50 | 288 | 7376.60 | 7557.47 | 77.2% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 4 | 8 | 3.48 | 223 | 2300.64 | 3459.03 | 45.3% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 4 | 32 | 3.46 | 222 | 9366.22 | 9369.07 | 57.2% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 1 | 8 | 0.81 | 208 | 9990.09 | 10028.62 | 48.6% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 2 | 8 | 1.49 | 383 | 5264.49 | 5569.55 | 113.9% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 4 | 8 | 0.87 | 224 | 9410.71 | 9412.12 | 56.1% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 4KiB | 1 | 8 | 13,915 | 54.36 | 0.59 | 1.24 | 37.3% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 1 | 32 | 14,147 | 55.26 | 2.32 | 5.72 | 38.0% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 2 | 8 | 12,999 | 50.78 | 0.51 | 2.34 | 48.4% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 2 | 32 | 13,301 | 51.96 | 2.08 | 9.85 | 49.4% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 4 | 8 | 17,442 | 68.13 | 0.39 | 1.71 | 47.5% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 4 | 32 | 20,041 | 78.29 | 1.34 | 5.69 | 51.3% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 1 | 8 | 12,948 | 202 | 0.65 | 1.30 | 33.8% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 1 | 32 | 13,072 | 204 | 2.52 | 5.89 | 38.0% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 2 | 8 | 12,657 | 198 | 0.52 | 2.33 | 48.8% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 2 | 32 | 12,954 | 202 | 2.17 | 10.14 | 49.5% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 4 | 8 | 16,909 | 264 | 0.40 | 1.83 | 50.3% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 4 | 32 | 19,701 | 308 | 1.38 | 5.67 | 42.4% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 1 | 8 | 10,740 | 671 | 0.81 | 1.46 | 38.9% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 1 | 32 | 10,709 | 669 | 3.08 | 6.41 | 39.0% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 2 | 8 | 10,818 | 676 | 0.64 | 2.49 | 49.0% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 2 | 32 | 10,847 | 678 | 2.65 | 10.53 | 48.1% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 4 | 8 | 14,308 | 894 | 0.49 | 1.90 | 51.3% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 4 | 32 | 16,073 | 1,005 | 1.70 | 6.50 | 53.4% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 1 | 8 | 2,818 | 2,818 | 3.18 | 3.78 | 44.8% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 1 | 32 | 2,816 | 2,816 | 11.74 | 12.89 | 49.1% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 2 | 8 | 3,267 | 3,267 | 2.20 | 6.76 | 60.0% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 2 | 32 | 2,911 | 2,911 | 9.46 | 31.56 | 57.0% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 4 | 8 | 4,768 | 4,768 | 1.47 | 5.19 | 75.6% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 4 | 32 | 4,589 | 4,589 | 6.28 | 19.37 | 72.6% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 1 | 8 | 149 | 2,388 | 54.07 | 92.89 | 50.1% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 1 | 32 | 143 | 2,285 | 215.89 | 384.51 | 50.9% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 2 | 8 | 257 | 4,112 | 29.77 | 64.64 | 98.1% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 2 | 32 | 174 | 2,788 | 127.43 | 283.10 | 100.6% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 4 | 8 | 208 | 3,335 | 27.26 | 46.78 | 104.1% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 4 | 32 | 273 | 4,368 | 113.42 | 213.37 | 100.2% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 1 | 8 | 47.94 | 3,068 | 167.59 | 291.01 | 54.4% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 1 | 32 | 46.54 | 2,979 | 613.59 | 1478.10 | 52.1% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 2 | 8 | 63.34 | 4,054 | 93.65 | 498.89 | 83.0% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 2 | 32 | 63.99 | 4,095 | 299.91 | 1618.02 | 94.0% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 4 | 8 | 80.45 | 5,149 | 98.81 | 144.51 | 106.1% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 4 | 32 | 73.70 | 4,717 | 428.48 | 655.84 | 92.3% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 1 | 8 | 12.20 | 3,124 | 629.88 | 1080.08 | 65.2% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 2 | 8 | 16.03 | 4,105 | 342.48 | 1547.80 | 107.3% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 4 | 8 | 20.01 | 5,121 | 398.90 | 506.63 | 108.2% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | Mixed | 4KiB | 1 | 1 | 1,627 | 6.36 | 0.21 | 1.76 | 8.2% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 1 | 8 | 6,054 | 23.65 | 0.83 | 10.76 | 25.4% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 1 | 16 | 5,898 | 23.04 | 1.76 | 26.93 | 25.6% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 1 | 32 | 6,760 | 26.41 | 3.42 | 40.02 | 28.4% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 1 | 64 | 7,844 | 30.64 | 6.42 | 45.85 | 32.5% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 2 | 1 | 4,317 | 16.86 | 0.11 | 0.81 | 13.3% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 2 | 8 | 17,379 | 67.89 | 0.20 | 2.03 | 43.3% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 2 | 16 | 20,650 | 80.66 | 0.45 | 3.40 | 49.9% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 2 | 32 | 21,089 | 82.38 | 1.12 | 6.31 | 50.3% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 2 | 64 | 18,036 | 70.45 | 2.39 | 12.73 | 43.0% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 4 | 1 | 4,094 | 15.99 | 0.16 | 0.64 | 18.6% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 4 | 8 | 14,301 | 55.86 | 0.35 | 2.66 | 51.7% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 4 | 16 | 17,817 | 69.60 | 0.57 | 4.28 | 52.6% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 4 | 32 | 19,795 | 77.32 | 1.05 | 7.39 | 51.6% | measured (2/2 runs) |
| AwanFS | Mixed | 4KiB | 4 | 64 | 20,799 | 81.25 | 2.16 | 12.97 | 51.2% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 1 | 1 | 1,675 | 26.17 | 0.21 | 2.23 | 8.6% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 1 | 8 | 4,473 | 69.89 | 0.83 | 11.74 | 22.4% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 1 | 16 | 4,490 | 70.16 | 1.77 | 56.49 | 22.3% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 1 | 32 | 5,952 | 93.00 | 3.54 | 46.81 | 29.1% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 1 | 64 | 6,050 | 94.53 | 6.79 | 90.60 | 27.9% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 2 | 1 | 3,777 | 59.02 | 0.11 | 0.99 | 13.6% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 2 | 8 | 15,999 | 250 | 0.22 | 2.18 | 47.1% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 2 | 16 | 19,393 | 303 | 0.47 | 3.43 | 53.5% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 2 | 32 | 19,928 | 311 | 1.14 | 6.31 | 54.7% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 2 | 64 | 18,047 | 282 | 2.90 | 13.13 | 54.7% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 4 | 1 | 3,774 | 58.97 | 0.17 | 0.71 | 19.3% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 4 | 8 | 12,903 | 202 | 0.36 | 3.04 | 54.0% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 4 | 16 | 15,706 | 245 | 0.61 | 4.94 | 55.3% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 4 | 32 | 17,417 | 272 | 1.21 | 8.12 | 56.1% | measured (2/2 runs) |
| AwanFS | Mixed | 16KiB | 4 | 64 | 18,536 | 290 | 2.47 | 13.80 | 56.6% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 1 | 1 | 1,892 | 118 | 0.24 | 2.15 | 14.8% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 1 | 8 | 4,265 | 267 | 1.19 | 13.06 | 30.5% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 1 | 16 | 4,564 | 285 | 2.53 | 23.35 | 31.4% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 1 | 32 | 4,569 | 286 | 5.00 | 46.98 | 32.3% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 1 | 64 | 5,036 | 315 | 9.39 | 45.96 | 35.0% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 2 | 1 | 3,144 | 197 | 0.14 | 1.14 | 17.0% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 2 | 8 | 11,167 | 698 | 0.32 | 3.42 | 54.2% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 2 | 16 | 12,582 | 786 | 0.68 | 6.48 | 60.0% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 2 | 32 | 13,540 | 846 | 1.35 | 11.45 | 61.5% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 2 | 64 | 13,729 | 858 | 2.92 | 21.27 | 61.4% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 4 | 1 | 2,950 | 184 | 0.21 | 0.98 | 21.8% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 4 | 8 | 9,673 | 605 | 0.48 | 3.77 | 62.5% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 4 | 16 | 11,069 | 692 | 0.87 | 6.52 | 66.4% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 4 | 32 | 12,168 | 761 | 1.79 | 10.85 | 67.5% | measured (2/2 runs) |
| AwanFS | Mixed | 64KiB | 4 | 64 | 13,046 | 815 | 3.49 | 18.94 | 67.1% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 1 | 1 | 425 | 425 | 0.54 | 14.55 | 28.9% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 1 | 8 | 561 | 561 | 6.29 | 199.44 | 38.2% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 1 | 16 | 641 | 641 | 12.28 | 222.10 | 41.3% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 1 | 32 | 643 | 643 | 17.20 | 325.35 | 40.2% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 1 | 64 | 822 | 822 | 50.06 | 294.45 | 49.0% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 2 | 1 | 651 | 651 | 0.37 | 8.86 | 36.7% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 2 | 8 | 957 | 957 | 0.82 | 48.45 | 46.5% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 2 | 16 | 969 | 969 | 2.17 | 88.72 | 48.9% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 2 | 32 | 990 | 990 | 5.22 | 198.88 | 52.1% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 2 | 64 | 987 | 987 | 11.32 | 478.63 | 53.6% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 4 | 1 | 692 | 692 | 0.50 | 5.87 | 41.9% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 4 | 8 | 1,611 | 1,611 | 1.73 | 37.47 | 88.9% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 4 | 16 | 1,569 | 1,569 | 4.62 | 73.61 | 82.8% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 4 | 32 | 1,751 | 1,751 | 13.05 | 101.20 | 94.6% | measured (2/2 runs) |
| AwanFS | Mixed | 1MiB | 4 | 64 | 1,521 | 1,521 | 27.32 | 258.29 | 90.0% | measured (2/2 runs) |
| AwanFS | Mixed | 16MiB | 1 | 1 | 29.31 | 469 | 6.38 | 154.40 | 25.5% | measured (2/2 runs) |
| AwanFS | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 2 | 1 | 33.36 | 534 | 4.44 | 117.23 | 24.4% | measured (2/2 runs) |
| AwanFS | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 4 | 1 | 77.18 | 1,235 | 5.53 | 44.10 | 57.7% | measured (2/2 runs) |
| AwanFS | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| AwanFS | Range GET | 4KiB | 1 | 1 | 5,648 | 22.06 | 0.16 | 0.25 | 40.7% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 1 | 8 | 6,416 | 25.06 | 1.12 | 3.33 | 55.9% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 1 | 16 | 6,418 | 25.07 | 2.15 | 7.17 | 55.7% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 1 | 32 | 6,337 | 24.75 | 4.29 | 14.74 | 55.5% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 1 | 64 | 6,180 | 24.14 | 8.58 | 30.55 | 55.6% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 2 | 1 | 10,726 | 41.90 | 0.09 | 0.11 | 41.5% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 2 | 8 | 10,855 | 42.40 | 0.64 | 2.17 | 42.0% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 2 | 16 | 10,724 | 41.89 | 1.28 | 4.58 | 41.2% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 2 | 32 | 10,578 | 41.32 | 2.53 | 9.64 | 42.1% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 2 | 64 | 9,972 | 38.95 | 5.15 | 20.91 | 42.3% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 4 | 1 | 9,208 | 35.97 | 0.10 | 0.15 | 39.2% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 4 | 8 | 7,567 | 29.56 | 0.88 | 3.36 | 50.7% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 4 | 16 | 7,494 | 29.27 | 1.71 | 7.39 | 52.2% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 4 | 32 | 7,322 | 28.60 | 3.44 | 14.93 | 51.2% | measured (2/2 runs) |
| AwanFS | Range GET | 4KiB | 4 | 64 | 7,325 | 28.61 | 6.76 | 30.00 | 49.7% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 1 | 1 | 5,422 | 21.18 | 0.17 | 0.25 | 41.0% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 1 | 8 | 6,367 | 24.87 | 1.12 | 3.50 | 55.7% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 1 | 16 | 6,438 | 25.15 | 2.14 | 7.30 | 55.9% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 1 | 32 | 6,328 | 24.72 | 4.35 | 14.65 | 56.3% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 1 | 64 | 6,207 | 24.24 | 8.69 | 30.39 | 55.4% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 2 | 1 | 10,689 | 41.75 | 0.09 | 0.11 | 41.7% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 2 | 8 | 10,773 | 42.08 | 0.65 | 2.13 | 42.7% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 2 | 16 | 10,581 | 41.33 | 1.31 | 4.58 | 42.9% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 2 | 32 | 10,197 | 39.83 | 2.65 | 9.85 | 42.6% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 2 | 64 | 9,937 | 38.82 | 5.18 | 20.52 | 42.7% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 4 | 1 | 9,019 | 35.23 | 0.11 | 0.15 | 39.2% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 4 | 8 | 7,531 | 29.42 | 0.88 | 3.41 | 52.2% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 4 | 16 | 7,508 | 29.33 | 1.72 | 7.12 | 51.9% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 4 | 32 | 7,418 | 28.98 | 3.40 | 14.83 | 51.1% | measured (2/2 runs) |
| AwanFS | Range GET | 16KiB | 4 | 64 | 7,368 | 28.78 | 6.69 | 30.59 | 49.9% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 1 | 1 | 5,527 | 21.59 | 0.18 | 0.22 | 40.5% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 1 | 8 | 6,438 | 25.15 | 1.11 | 3.33 | 56.4% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 1 | 16 | 6,372 | 24.89 | 2.14 | 7.47 | 55.4% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 1 | 32 | 6,307 | 24.64 | 4.39 | 14.68 | 57.1% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 1 | 64 | 6,150 | 24.02 | 8.57 | 30.94 | 56.2% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 2 | 1 | 10,126 | 39.55 | 0.10 | 0.12 | 41.2% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 2 | 8 | 10,772 | 42.08 | 0.65 | 2.14 | 45.0% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 2 | 16 | 10,575 | 41.31 | 1.30 | 4.59 | 44.7% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 2 | 32 | 10,383 | 40.56 | 2.56 | 9.72 | 43.9% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 2 | 64 | 10,076 | 39.36 | 5.11 | 20.48 | 45.0% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 4 | 1 | 8,935 | 34.90 | 0.11 | 0.15 | 39.7% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 4 | 8 | 7,546 | 29.48 | 0.88 | 3.40 | 53.5% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 4 | 16 | 7,460 | 29.14 | 1.72 | 7.27 | 53.4% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 4 | 32 | 7,419 | 28.98 | 3.39 | 14.63 | 52.5% | measured (2/2 runs) |
| AwanFS | Range GET | 64KiB | 4 | 64 | 7,345 | 28.69 | 6.71 | 30.06 | 50.7% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 1 | 1 | 5,815 | 22.71 | 0.16 | 0.25 | 41.5% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 1 | 8 | 6,383 | 24.94 | 1.12 | 3.39 | 57.4% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 1 | 16 | 6,398 | 24.99 | 2.16 | 7.25 | 57.1% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 1 | 32 | 6,316 | 24.67 | 4.31 | 14.89 | 58.0% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 1 | 64 | 6,103 | 23.84 | 8.83 | 30.73 | 57.6% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 2 | 1 | 10,099 | 39.45 | 0.09 | 0.19 | 42.5% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 2 | 8 | 10,894 | 42.55 | 0.64 | 2.15 | 44.0% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 2 | 16 | 10,872 | 42.47 | 1.26 | 4.56 | 44.6% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 2 | 32 | 10,415 | 40.68 | 2.57 | 9.65 | 44.1% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 2 | 64 | 9,942 | 38.84 | 5.16 | 20.77 | 43.8% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 4 | 1 | 8,866 | 34.63 | 0.11 | 0.16 | 40.2% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 4 | 8 | 7,508 | 29.33 | 0.88 | 3.41 | 52.9% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 4 | 16 | 7,413 | 28.96 | 1.74 | 7.30 | 53.6% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 4 | 32 | 7,409 | 28.94 | 3.40 | 14.86 | 52.0% | measured (2/2 runs) |
| AwanFS | Range GET | 1MiB | 4 | 64 | 7,347 | 28.70 | 6.75 | 29.87 | 51.0% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 1 | 1 | 5,024 | 19.63 | 0.20 | 0.27 | 47.2% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 1 | 8 | 6,300 | 24.61 | 1.10 | 3.60 | 66.3% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 1 | 16 | 6,288 | 24.56 | 2.17 | 7.46 | 66.9% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 1 | 32 | 6,172 | 24.11 | 4.53 | 14.75 | 66.5% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 1 | 64 | 6,061 | 23.68 | 9.68 | 29.54 | 66.1% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 2 | 1 | 9,528 | 37.22 | 0.10 | 0.13 | 60.7% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 2 | 8 | 10,809 | 42.22 | 0.67 | 1.94 | 62.1% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 2 | 16 | 10,595 | 41.39 | 1.36 | 4.10 | 63.8% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 2 | 32 | 10,301 | 40.24 | 2.85 | 8.81 | 63.6% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 2 | 64 | 9,996 | 39.05 | 6.05 | 18.02 | 63.0% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 4 | 1 | 7,918 | 30.93 | 0.11 | 0.24 | 57.2% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 4 | 8 | 7,067 | 27.61 | 1.00 | 3.07 | 67.0% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 4 | 16 | 7,041 | 27.50 | 1.97 | 6.49 | 67.8% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 4 | 32 | 6,953 | 27.16 | 3.86 | 13.33 | 67.4% | measured (2/2 runs) |
| AwanFS | Range GET | 16MiB | 4 | 64 | 6,799 | 26.56 | 7.79 | 27.64 | 67.1% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 1 | 8 | 976 | 3.81 | 7.20 | 45.97 | 26.1% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 1 | 32 | 1,039 | 4.06 | 30.17 | 58.03 | 27.3% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 2 | 8 | 1,230 | 4.80 | 5.70 | 23.49 | 53.2% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 2 | 32 | 1,321 | 5.16 | 21.47 | 97.40 | 54.4% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 4 | 8 | 1,897 | 7.41 | 3.09 | 21.97 | 64.1% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 4 | 32 | 1,988 | 7.77 | 11.74 | 94.92 | 66.2% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 1 | 8 | 1,048 | 16.37 | 6.80 | 40.95 | 29.8% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 1 | 32 | 945 | 14.76 | 28.08 | 124.45 | 27.8% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 2 | 8 | 1,183 | 18.49 | 5.98 | 22.32 | 51.6% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 2 | 32 | 1,196 | 18.68 | 25.64 | 73.25 | 51.2% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 4 | 8 | 2,035 | 31.80 | 3.09 | 19.45 | 70.8% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 4 | 32 | 1,825 | 28.52 | 12.72 | 98.25 | 68.2% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 1 | 8 | 743 | 46.45 | 9.82 | 49.70 | 28.2% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 1 | 32 | 778 | 48.61 | 37.21 | 219.04 | 28.3% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 2 | 8 | 1,025 | 64.06 | 6.71 | 25.98 | 58.2% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 2 | 32 | 996 | 62.27 | 25.71 | 240.57 | 55.9% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 4 | 8 | 1,457 | 91.06 | 4.64 | 21.30 | 65.9% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 4 | 32 | 1,257 | 78.58 | 19.98 | 105.67 | 60.4% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 1 | 8 | 113 | 113 | 69.21 | 151.49 | 18.7% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 1 | 32 | 122 | 122 | 265.99 | 509.64 | 21.1% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 2 | 8 | 318 | 318 | 24.50 | 47.41 | 62.0% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 2 | 32 | 326 | 326 | 96.53 | 201.37 | 64.9% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 4 | 8 | 164 | 164 | 42.36 | 204.88 | 33.6% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 4 | 32 | 192 | 192 | 161.05 | 324.84 | 39.8% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 1 | 8 | 11.08 | 177 | 637.84 | 1299.91 | 27.7% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 1 | 32 | 10.77 | 172 | 3072.50 | 4139.79 | 29.1% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 2 | 8 | 25.55 | 409 | 300.24 | 619.30 | 77.2% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 2 | 32 | 23.33 | 373 | 1265.84 | 2473.49 | 78.2% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 4 | 8 | 12.58 | 201 | 647.64 | 953.02 | 35.4% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 4 | 32 | 13.13 | 210 | 2074.74 | 3934.61 | 41.6% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 1 | 8 | 2.59 | 166 | 3000.82 | 3763.98 | 33.0% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 1 | 32 | 2.83 | 181 | 11332.68 | 11430.15 | 42.6% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 2 | 8 | 5.60 | 359 | 1493.95 | 1821.12 | 81.1% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 2 | 32 | 5.16 | 330 | 6386.95 | 6396.02 | 85.4% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 4 | 8 | 3.15 | 202 | 2578.05 | 2792.24 | 45.2% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 4 | 32 | 3.29 | 211 | 9559.76 | 9763.70 | 56.6% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 1 | 8 | 0.74 | 189 | 10743.32 | 10853.45 | 43.7% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 2 | 8 | 1.49 | 380 | 5325.18 | 6195.80 | 108.7% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 4 | 8 | 0.82 | 209 | 9790.66 | 10044.55 | 53.6% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 4KiB | 1 | 8 | 3,112 | 12.16 | 2.31 | 7.41 | 40.9% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 1 | 32 | 3,090 | 12.07 | 10.10 | 22.36 | 40.9% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 2 | 8 | 3,719 | 14.53 | 1.93 | 6.66 | 77.8% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 2 | 32 | 3,814 | 14.90 | 7.64 | 23.84 | 79.9% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 4 | 8 | 6,052 | 23.64 | 1.16 | 4.27 | 95.7% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 4 | 32 | 7,105 | 27.75 | 3.96 | 14.42 | 110.7% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 1 | 8 | 2,923 | 45.67 | 2.44 | 8.24 | 40.7% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 1 | 32 | 3,036 | 47.44 | 10.26 | 23.26 | 41.2% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 2 | 8 | 3,755 | 58.67 | 1.93 | 6.90 | 79.0% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 2 | 32 | 3,731 | 58.30 | 7.86 | 24.11 | 80.1% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 4 | 8 | 6,494 | 101 | 1.07 | 4.04 | 106.6% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 4 | 32 | 6,788 | 106 | 4.14 | 15.06 | 110.6% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 1 | 8 | 2,564 | 160 | 2.81 | 9.22 | 41.5% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 1 | 32 | 2,512 | 157 | 11.88 | 29.71 | 42.9% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 2 | 8 | 3,298 | 206 | 2.13 | 8.02 | 80.8% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 2 | 32 | 3,262 | 204 | 8.90 | 27.76 | 85.7% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 4 | 8 | 5,778 | 361 | 1.19 | 4.57 | 105.9% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 4 | 32 | 5,938 | 371 | 4.62 | 18.38 | 113.1% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 1 | 8 | 916 | 916 | 8.42 | 20.99 | 42.1% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 1 | 32 | 927 | 927 | 31.89 | 84.66 | 42.6% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 2 | 8 | 1,287 | 1,287 | 5.48 | 18.17 | 91.3% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 2 | 32 | 1,327 | 1,327 | 21.67 | 54.34 | 91.5% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 4 | 8 | 2,217 | 2,217 | 3.19 | 10.25 | 100.3% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 4 | 32 | 2,321 | 2,321 | 11.87 | 42.81 | 103.8% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 1 | 8 | 109 | 1,738 | 73.26 | 109.81 | 49.2% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 1 | 32 | 114 | 1,825 | 278.02 | 387.85 | 48.7% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 2 | 8 | 185 | 2,963 | 41.24 | 91.11 | 101.4% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 2 | 32 | 216 | 3,463 | 138.83 | 306.82 | 104.9% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 4 | 8 | 261 | 4,178 | 29.15 | 57.87 | 108.5% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 4 | 32 | 258 | 4,135 | 118.29 | 240.04 | 95.4% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 1 | 8 | 27.15 | 1,737 | 279.44 | 663.76 | 54.1% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 1 | 32 | 27.76 | 1,777 | 1108.59 | 2491.62 | 57.4% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 2 | 8 | 45.16 | 2,890 | 169.56 | 359.33 | 114.2% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 2 | 32 | 56.83 | 3,637 | 540.67 | 941.37 | 114.2% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 4 | 8 | 66.88 | 4,280 | 117.06 | 181.92 | 112.4% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 4 | 32 | 67.43 | 4,316 | 467.92 | 705.01 | 90.6% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 1 | 8 | 7.02 | 1,798 | 1140.31 | 1676.14 | 63.1% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 2 | 8 | 12.76 | 3,267 | 625.53 | 1231.56 | 133.3% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 4 | 8 | 17.34 | 4,438 | 456.81 | 577.75 | 106.3% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | Mixed | 4KiB | 1 | 1 | 1,131 | 4.42 | 0.45 | 3.63 | 22.8% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 1 | 8 | 1,367 | 5.34 | 2.95 | 99.65 | 25.2% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 1 | 16 | 1,769 | 6.91 | 6.77 | 58.84 | 30.4% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 1 | 32 | 1,559 | 6.09 | 15.73 | 144.77 | 28.2% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 1 | 64 | 1,683 | 6.58 | 32.31 | 217.09 | 29.9% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 2 | 1 | 2,049 | 8.00 | 0.35 | 1.20 | 39.7% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 2 | 8 | 4,611 | 18.01 | 1.40 | 6.23 | 64.4% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 2 | 16 | 4,819 | 18.82 | 2.84 | 10.43 | 67.4% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 2 | 32 | 4,605 | 17.99 | 6.08 | 20.00 | 64.0% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 2 | 64 | 4,580 | 17.89 | 13.07 | 34.75 | 62.6% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 4 | 1 | 1,713 | 6.69 | 0.48 | 1.17 | 42.7% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 4 | 8 | 5,433 | 21.22 | 1.18 | 4.90 | 101.2% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 4 | 16 | 5,830 | 22.77 | 2.32 | 8.77 | 102.3% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 4 | 32 | 6,116 | 23.89 | 4.50 | 16.10 | 105.4% | measured (2/2 runs) |
| MinIO | Mixed | 4KiB | 4 | 64 | 6,170 | 24.10 | 9.02 | 32.65 | 106.0% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 1 | 1 | 1,246 | 19.47 | 0.42 | 5.71 | 24.0% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 1 | 8 | 1,520 | 23.75 | 2.98 | 46.33 | 28.2% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 1 | 16 | 1,668 | 26.07 | 7.15 | 73.52 | 31.1% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 1 | 32 | 1,595 | 24.92 | 17.32 | 99.39 | 30.1% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 1 | 64 | 1,681 | 26.27 | 36.28 | 103.61 | 34.6% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 2 | 1 | 2,002 | 31.29 | 0.35 | 1.36 | 38.2% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 2 | 8 | 4,032 | 63.00 | 1.61 | 7.41 | 62.4% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 2 | 16 | 3,906 | 61.03 | 3.34 | 15.47 | 62.8% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 2 | 32 | 4,201 | 65.63 | 6.68 | 22.93 | 64.9% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 2 | 64 | 4,181 | 65.33 | 14.43 | 38.71 | 64.8% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 4 | 1 | 1,703 | 26.62 | 0.48 | 1.14 | 42.1% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 4 | 8 | 5,121 | 80.01 | 1.22 | 5.39 | 100.5% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 4 | 16 | 5,453 | 85.20 | 2.46 | 9.37 | 103.2% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 4 | 32 | 5,697 | 89.01 | 4.87 | 16.89 | 105.8% | measured (2/2 runs) |
| MinIO | Mixed | 16KiB | 4 | 64 | 5,788 | 90.44 | 9.66 | 34.97 | 105.8% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 1 | 1 | 822 | 51.38 | 0.48 | 7.34 | 22.2% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 1 | 8 | 1,261 | 78.81 | 3.25 | 51.60 | 27.3% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 1 | 16 | 1,293 | 80.80 | 8.23 | 93.17 | 29.4% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 1 | 32 | 827 | 51.71 | 17.02 | 413.59 | 20.4% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 1 | 64 | 1,525 | 95.32 | 41.96 | 94.31 | 31.8% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 2 | 1 | 1,584 | 98.97 | 0.41 | 2.37 | 43.2% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 2 | 8 | 3,513 | 220 | 1.92 | 7.58 | 66.8% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 2 | 16 | 3,505 | 219 | 3.89 | 14.62 | 66.9% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 2 | 32 | 3,573 | 223 | 7.88 | 26.57 | 65.6% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 2 | 64 | 3,610 | 226 | 16.80 | 43.89 | 66.1% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 4 | 1 | 1,468 | 91.77 | 0.53 | 1.45 | 48.4% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 4 | 8 | 4,166 | 260 | 1.50 | 6.76 | 105.0% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 4 | 16 | 4,492 | 281 | 3.01 | 11.31 | 106.8% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 4 | 32 | 4,481 | 280 | 6.11 | 22.41 | 106.9% | measured (2/2 runs) |
| MinIO | Mixed | 64KiB | 4 | 64 | 4,480 | 280 | 12.57 | 43.83 | 107.2% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 1 | 1 | 371 | 371 | 1.05 | 20.90 | 31.3% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 1 | 8 | 417 | 417 | 16.90 | 57.16 | 34.0% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 1 | 16 | 396 | 396 | 35.78 | 128.68 | 32.7% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 1 | 32 | 358 | 358 | 60.08 | 439.27 | 28.4% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 1 | 64 | 423 | 423 | 107.23 | 643.84 | 33.9% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 2 | 1 | 575 | 575 | 0.83 | 8.34 | 41.6% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 2 | 8 | 793 | 793 | 5.31 | 51.67 | 49.9% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 2 | 16 | 790 | 790 | 14.24 | 93.74 | 53.3% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 2 | 32 | 801 | 801 | 33.95 | 183.13 | 52.5% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 2 | 64 | 841 | 841 | 44.45 | 400.88 | 57.8% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 4 | 1 | 541 | 541 | 1.12 | 5.33 | 52.7% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 4 | 8 | 1,333 | 1,333 | 4.36 | 21.16 | 115.9% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 4 | 16 | 1,344 | 1,344 | 9.96 | 37.74 | 110.3% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 4 | 32 | 1,363 | 1,363 | 21.70 | 66.37 | 111.6% | measured (2/2 runs) |
| MinIO | Mixed | 1MiB | 4 | 64 | 1,353 | 1,353 | 44.09 | 117.39 | 111.8% | measured (2/2 runs) |
| MinIO | Mixed | 16MiB | 1 | 1 | 28.00 | 448 | 9.64 | 162.18 | 26.9% | measured (2/2 runs) |
| MinIO | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 2 | 1 | 31.69 | 507 | 7.18 | 115.64 | 27.9% | measured (2/2 runs) |
| MinIO | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 4 | 1 | 59.40 | 950 | 8.19 | 48.41 | 61.5% | measured (2/2 runs) |
| MinIO | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| MinIO | Range GET | 4KiB | 1 | 1 | 2,475 | 9.67 | 0.37 | 0.50 | 77.0% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 1 | 8 | 3,247 | 12.68 | 2.25 | 7.24 | 99.9% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 1 | 16 | 3,237 | 12.65 | 4.66 | 12.09 | 99.5% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 1 | 32 | 3,176 | 12.41 | 9.89 | 21.66 | 100.6% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 1 | 64 | 3,112 | 12.16 | 20.20 | 41.45 | 99.6% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 2 | 1 | 3,288 | 12.84 | 0.30 | 0.38 | 104.7% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 2 | 8 | 8,498 | 33.19 | 0.85 | 3.05 | 197.6% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 2 | 16 | 8,297 | 32.41 | 1.69 | 5.90 | 194.2% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 2 | 32 | 8,115 | 31.70 | 3.46 | 12.36 | 192.5% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 2 | 64 | 7,940 | 31.01 | 7.21 | 24.00 | 191.6% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 4 | 1 | 2,316 | 9.05 | 0.42 | 0.55 | 100.5% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 4 | 8 | 4,595 | 17.95 | 1.54 | 4.70 | 179.1% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 4 | 16 | 4,615 | 18.03 | 3.04 | 9.74 | 181.3% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 4 | 32 | 4,562 | 17.82 | 6.06 | 20.73 | 179.6% | measured (2/2 runs) |
| MinIO | Range GET | 4KiB | 4 | 64 | 4,457 | 17.41 | 12.34 | 42.46 | 176.2% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 1 | 1 | 2,066 | 8.07 | 0.46 | 0.82 | 77.0% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 1 | 8 | 3,059 | 11.95 | 2.38 | 7.58 | 100.1% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 1 | 16 | 3,033 | 11.85 | 5.11 | 12.75 | 99.8% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 1 | 32 | 3,016 | 11.78 | 10.32 | 23.33 | 100.1% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 1 | 64 | 2,952 | 11.53 | 21.38 | 46.42 | 100.1% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 2 | 1 | 3,099 | 12.11 | 0.31 | 0.43 | 109.0% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 2 | 8 | 7,652 | 29.89 | 0.92 | 3.58 | 198.1% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 2 | 16 | 7,729 | 30.19 | 1.83 | 6.45 | 196.0% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 2 | 32 | 7,460 | 29.14 | 3.70 | 13.28 | 198.2% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 2 | 64 | 7,295 | 28.49 | 7.86 | 24.53 | 195.0% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 4 | 1 | 2,253 | 8.80 | 0.43 | 0.57 | 106.0% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 4 | 8 | 4,549 | 17.77 | 1.55 | 4.94 | 187.0% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 4 | 16 | 4,590 | 17.93 | 3.05 | 10.26 | 187.8% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 4 | 32 | 4,558 | 17.80 | 6.04 | 20.69 | 185.4% | measured (2/2 runs) |
| MinIO | Range GET | 16KiB | 4 | 64 | 4,436 | 17.33 | 12.24 | 43.56 | 182.3% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 1 | 1 | 2,170 | 8.48 | 0.43 | 1.34 | 80.0% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 1 | 8 | 2,866 | 11.20 | 2.42 | 8.41 | 100.4% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 1 | 16 | 2,877 | 11.24 | 5.24 | 13.53 | 99.9% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 1 | 32 | 2,839 | 11.09 | 10.75 | 24.66 | 100.5% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 1 | 64 | 2,788 | 10.89 | 22.25 | 44.93 | 99.7% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 2 | 1 | 2,961 | 11.57 | 0.32 | 0.87 | 111.5% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 2 | 8 | 6,896 | 26.94 | 0.99 | 4.25 | 198.4% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 2 | 16 | 7,034 | 27.48 | 1.97 | 7.22 | 199.5% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 2 | 32 | 6,936 | 27.10 | 4.01 | 14.86 | 199.1% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 2 | 64 | 6,568 | 25.66 | 8.68 | 28.95 | 199.9% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 4 | 1 | 2,105 | 8.22 | 0.45 | 0.70 | 114.2% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 4 | 8 | 4,389 | 17.14 | 1.58 | 5.17 | 201.0% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 4 | 16 | 4,475 | 17.48 | 3.08 | 10.94 | 205.9% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 4 | 32 | 4,474 | 17.48 | 6.13 | 21.83 | 203.0% | measured (2/2 runs) |
| MinIO | Range GET | 64KiB | 4 | 64 | 4,451 | 17.39 | 12.38 | 43.83 | 199.7% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 1 | 1 | 1,558 | 6.09 | 0.56 | 2.71 | 88.5% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 1 | 8 | 1,699 | 6.64 | 4.30 | 12.65 | 100.5% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 1 | 16 | 1,745 | 6.81 | 8.52 | 21.45 | 99.6% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 1 | 32 | 1,688 | 6.59 | 18.88 | 38.38 | 100.0% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 1 | 64 | 1,681 | 6.57 | 36.61 | 71.93 | 99.8% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 2 | 1 | 1,821 | 7.11 | 0.51 | 1.69 | 120.0% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 2 | 8 | 3,561 | 13.91 | 1.87 | 7.72 | 199.1% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 2 | 16 | 3,470 | 13.55 | 3.93 | 14.17 | 200.6% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 2 | 32 | 3,504 | 13.69 | 8.13 | 25.52 | 199.6% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 2 | 64 | 3,440 | 13.44 | 16.63 | 41.90 | 199.3% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 4 | 1 | 1,269 | 4.96 | 0.75 | 1.32 | 127.5% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 4 | 8 | 3,077 | 12.02 | 2.19 | 7.52 | 281.7% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 4 | 16 | 3,328 | 13.00 | 4.15 | 15.78 | 298.2% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 4 | 32 | 3,258 | 12.73 | 8.44 | 29.58 | 295.3% | measured (2/2 runs) |
| MinIO | Range GET | 1MiB | 4 | 64 | 3,207 | 12.53 | 18.05 | 54.20 | 295.8% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 1 | 1 | 1,370 | 5.35 | 0.57 | 3.50 | 90.3% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 1 | 8 | 1,519 | 5.93 | 4.56 | 14.96 | 100.1% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 1 | 16 | 1,592 | 6.22 | 9.23 | 25.07 | 100.1% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 1 | 32 | 1,603 | 6.26 | 19.20 | 43.34 | 100.0% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 1 | 64 | 1,513 | 5.91 | 39.12 | 79.07 | 100.0% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 2 | 1 | 1,717 | 6.71 | 0.49 | 2.47 | 127.3% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 2 | 8 | 3,339 | 13.04 | 1.96 | 8.45 | 199.6% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 2 | 16 | 3,397 | 13.27 | 3.88 | 16.07 | 199.6% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 2 | 32 | 3,366 | 13.15 | 8.27 | 27.69 | 199.8% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 2 | 64 | 3,264 | 12.75 | 17.28 | 49.24 | 199.3% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 4 | 1 | 1,303 | 5.09 | 0.70 | 2.42 | 137.3% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 4 | 8 | 3,018 | 11.79 | 2.23 | 7.78 | 286.9% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 4 | 16 | 3,184 | 12.44 | 4.20 | 17.82 | 297.5% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 4 | 32 | 3,270 | 12.77 | 8.23 | 32.14 | 301.6% | measured (2/2 runs) |
| MinIO | Range GET | 16MiB | 4 | 64 | 3,280 | 12.81 | 17.16 | 61.20 | 302.2% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 1 | 8 | 1,217 | 4.76 | 5.86 | 31.27 | 35.2% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 1 | 32 | 1,048 | 4.09 | 24.02 | 203.06 | 34.4% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 2 | 8 | 1,530 | 5.98 | 4.88 | 15.17 | 66.9% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 2 | 32 | 1,555 | 6.08 | 19.73 | 31.86 | 68.3% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 4 | 8 | 1,286 | 5.02 | 3.43 | 76.80 | 47.9% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 4 | 32 | 1,629 | 6.36 | 13.65 | 184.70 | 63.1% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 1 | 8 | 1,231 | 19.24 | 6.19 | 13.83 | 40.8% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 1 | 32 | 860 | 13.43 | 26.13 | 232.83 | 30.5% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 2 | 8 | 1,442 | 22.53 | 5.18 | 14.69 | 65.6% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 2 | 32 | 1,512 | 23.63 | 20.42 | 33.01 | 69.5% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 4 | 8 | 1,335 | 20.86 | 3.86 | 71.61 | 57.3% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 4 | 32 | 1,157 | 18.07 | 16.17 | 307.25 | 50.7% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 1 | 8 | 943 | 58.96 | 7.88 | 20.56 | 38.5% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 1 | 32 | 1,000 | 62.52 | 31.07 | 53.26 | 41.6% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 2 | 8 | 1,272 | 79.49 | 5.91 | 15.54 | 68.6% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 2 | 32 | 1,309 | 81.81 | 23.85 | 35.35 | 71.4% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 4 | 8 | 796 | 49.77 | 5.39 | 115.82 | 43.6% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 4 | 32 | 938 | 58.63 | 26.09 | 169.20 | 48.9% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 1 | 8 | 127 | 127 | 60.94 | 140.08 | 32.1% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 1 | 32 | 142 | 142 | 219.29 | 387.02 | 37.4% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 2 | 8 | 248 | 248 | 31.64 | 52.50 | 76.2% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 2 | 32 | 248 | 248 | 126.05 | 227.17 | 79.2% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 4 | 8 | 164 | 164 | 44.08 | 134.63 | 48.4% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 4 | 32 | 148 | 148 | 237.86 | 447.19 | 44.8% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 1 | 8 | 8.74 | 140 | 863.78 | 1357.29 | 32.7% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 1 | 32 | 10.10 | 162 | 2845.33 | 4468.21 | 43.6% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 2 | 8 | 21.92 | 351 | 342.79 | 625.20 | 100.1% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 2 | 32 | 20.99 | 336 | 1381.49 | 2796.08 | 106.5% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 4 | 8 | 11.25 | 180 | 715.89 | 949.67 | 45.9% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 4 | 32 | 13.14 | 210 | 2489.95 | 3236.97 | 62.3% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 1 | 8 | 2.25 | 144 | 3580.55 | 3816.60 | 43.5% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 1 | 32 | 2.16 | 138 | 14923.05 | 14944.71 | 51.0% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 2 | 8 | 5.13 | 328 | 1576.63 | 2494.21 | 112.6% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 2 | 32 | 3.69 | 236 | 8638.51 | 8662.29 | 100.6% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 4 | 8 | 2.87 | 184 | 2967.65 | 3011.91 | 58.5% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 4 | 32 | 3.09 | 198 | 10514.37 | 10533.64 | 77.1% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 1 | 8 | 0.71 | 183 | 11260.63 | 11265.42 | 61.3% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 2 | 8 | 1.25 | 321 | 6381.63 | 6384.08 | 121.5% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 4 | 8 | 0.82 | 210 | 9787.23 | 9789.00 | 76.4% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 4KiB | 1 | 8 | 5,597 | 21.86 | 1.04 | 10.19 | 44.0% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 1 | 32 | 5,706 | 22.29 | 5.27 | 14.51 | 44.2% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 2 | 8 | 8,616 | 33.66 | 0.85 | 3.57 | 74.4% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 2 | 32 | 8,014 | 31.30 | 3.55 | 16.83 | 69.8% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 4 | 8 | 10,619 | 41.48 | 0.69 | 2.10 | 79.0% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 4 | 32 | 12,023 | 46.96 | 2.44 | 7.88 | 92.0% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 1 | 8 | 5,556 | 86.81 | 1.05 | 10.22 | 44.1% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 1 | 32 | 5,673 | 88.64 | 5.31 | 14.58 | 44.0% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 2 | 8 | 8,378 | 131 | 0.86 | 3.61 | 73.8% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 2 | 32 | 6,131 | 95.80 | 3.42 | 10.73 | 77.3% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 4 | 8 | 10,604 | 166 | 0.69 | 2.08 | 81.7% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 4 | 32 | 11,696 | 183 | 2.45 | 8.62 | 90.2% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 1 | 8 | 5,060 | 316 | 1.14 | 10.35 | 44.7% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 1 | 32 | 5,053 | 316 | 5.92 | 15.56 | 44.5% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 2 | 8 | 7,696 | 481 | 0.92 | 3.92 | 74.9% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 2 | 32 | 8,024 | 501 | 3.73 | 11.34 | 78.0% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 4 | 8 | 9,598 | 600 | 0.77 | 2.25 | 82.8% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 4 | 32 | 10,358 | 647 | 2.81 | 9.36 | 84.4% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 1 | 8 | 598 | 598 | 12.12 | 30.68 | 52.1% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 1 | 32 | 584 | 584 | 53.39 | 99.01 | 53.4% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 2 | 8 | 840 | 840 | 8.93 | 19.92 | 96.8% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 2 | 32 | 838 | 838 | 37.63 | 65.76 | 98.8% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 4 | 8 | 1,425 | 1,425 | 5.33 | 10.93 | 120.8% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 4 | 32 | 1,526 | 1,526 | 20.25 | 40.12 | 126.0% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 1 | 8 | 40.78 | 652 | 194.80 | 304.23 | 51.0% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 1 | 32 | 41.53 | 665 | 730.74 | 1224.47 | 57.8% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 2 | 8 | 58.62 | 938 | 133.83 | 224.72 | 104.3% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 2 | 32 | 59.22 | 948 | 524.41 | 812.87 | 121.3% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 4 | 8 | 112 | 1,786 | 70.71 | 118.78 | 156.3% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 4 | 32 | 74.48 | 1,192 | 284.89 | 484.02 | 149.4% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 1 | 8 | 10.23 | 654 | 753.53 | 1123.59 | 58.9% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 1 | 32 | 10.43 | 668 | 2880.77 | 3332.69 | 66.0% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 2 | 8 | 14.59 | 934 | 535.74 | 828.04 | 123.9% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 2 | 32 | 14.87 | 952 | 2074.00 | 2380.76 | 134.2% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 4 | 8 | 28.24 | 1,808 | 280.31 | 441.34 | 165.4% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 4 | 32 | 28.47 | 1,822 | 1082.31 | 1494.96 | 139.0% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 1 | 8 | 2.67 | 683 | 2775.48 | 3576.95 | 74.4% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 2 | 8 | 3.73 | 955 | 2109.85 | 2527.30 | 154.2% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 4 | 8 | 7.16 | 1,833 | 1092.91 | 1421.07 | 163.8% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | Mixed | 4KiB | 1 | 1 | 1,497 | 5.85 | 0.33 | 2.48 | 25.5% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 1 | 8 | 2,211 | 8.64 | 1.33 | 40.57 | 33.1% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 1 | 16 | 2,429 | 9.49 | 3.26 | 69.71 | 35.9% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 1 | 32 | 2,751 | 10.74 | 7.76 | 78.83 | 40.2% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 1 | 64 | 2,314 | 9.04 | 15.68 | 276.91 | 37.2% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 2 | 1 | 2,356 | 9.20 | 0.22 | 1.63 | 31.3% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 2 | 8 | 6,705 | 26.19 | 0.57 | 5.73 | 77.0% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 2 | 16 | 7,069 | 27.61 | 1.45 | 9.71 | 80.4% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 2 | 32 | 6,974 | 27.24 | 3.52 | 17.95 | 76.9% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 2 | 64 | 7,103 | 27.75 | 8.01 | 25.68 | 81.8% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 4 | 1 | 1,924 | 7.52 | 0.37 | 1.27 | 37.1% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 4 | 8 | 6,336 | 24.75 | 0.87 | 4.45 | 102.9% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 4 | 16 | 6,698 | 26.16 | 1.93 | 7.73 | 104.1% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 4 | 32 | 6,823 | 26.65 | 4.22 | 13.38 | 102.2% | measured (2/2 runs) |
| RustFS | Mixed | 4KiB | 4 | 64 | 7,651 | 29.89 | 7.38 | 25.45 | 113.7% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 1 | 1 | 1,390 | 21.73 | 0.33 | 4.57 | 24.4% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 1 | 8 | 2,137 | 33.39 | 1.38 | 34.68 | 35.3% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 1 | 16 | 2,648 | 41.38 | 3.38 | 34.76 | 39.7% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 1 | 32 | 1,934 | 30.21 | 7.12 | 214.71 | 32.3% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 1 | 64 | 1,707 | 26.67 | 13.65 | 533.57 | 30.7% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 2 | 1 | 2,185 | 34.14 | 0.24 | 1.75 | 32.0% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 2 | 8 | 5,988 | 93.56 | 0.59 | 7.92 | 74.8% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 2 | 16 | 6,436 | 101 | 1.41 | 13.53 | 78.9% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 2 | 32 | 6,858 | 107 | 3.28 | 21.22 | 81.0% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 2 | 64 | 6,633 | 104 | 7.54 | 47.15 | 80.3% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 4 | 1 | 1,837 | 28.71 | 0.38 | 1.35 | 38.6% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 4 | 8 | 6,017 | 94.01 | 0.89 | 4.91 | 103.2% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 4 | 16 | 6,662 | 104 | 1.81 | 8.28 | 109.2% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 4 | 32 | 7,130 | 111 | 3.80 | 13.15 | 112.1% | measured (2/2 runs) |
| RustFS | Mixed | 16KiB | 4 | 64 | 7,327 | 114 | 7.29 | 28.42 | 113.8% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 1 | 1 | 1,036 | 64.78 | 0.37 | 11.49 | 22.5% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 1 | 8 | 1,240 | 77.50 | 1.67 | 140.40 | 26.8% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 1 | 16 | 1,430 | 89.35 | 3.70 | 143.32 | 29.2% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 1 | 32 | 1,873 | 117 | 9.32 | 110.98 | 35.3% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 1 | 64 | 2,309 | 144 | 19.32 | 125.19 | 42.3% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 2 | 1 | 1,867 | 117 | 0.28 | 2.02 | 33.2% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 2 | 8 | 5,254 | 328 | 0.72 | 7.52 | 76.6% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 2 | 16 | 5,529 | 346 | 1.63 | 13.46 | 79.9% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 2 | 32 | 5,569 | 348 | 3.92 | 23.34 | 81.9% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 2 | 64 | 5,479 | 342 | 5.70 | 58.48 | 81.3% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 4 | 1 | 1,586 | 99.16 | 0.42 | 1.61 | 39.1% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 4 | 8 | 5,118 | 320 | 1.02 | 5.85 | 102.9% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 4 | 16 | 5,640 | 352 | 2.11 | 9.99 | 108.5% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 4 | 32 | 5,943 | 371 | 4.35 | 17.67 | 111.3% | measured (2/2 runs) |
| RustFS | Mixed | 64KiB | 4 | 64 | 6,073 | 380 | 8.62 | 34.49 | 112.9% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 1 | 1 | 174 | 174 | 1.96 | 112.56 | 33.8% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 1 | 8 | 271 | 271 | 11.64 | 293.33 | 39.4% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 1 | 16 | 351 | 351 | 29.85 | 197.48 | 44.2% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 1 | 32 | 336 | 336 | 60.66 | 460.25 | 45.1% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 1 | 64 | 362 | 362 | 117.76 | 617.90 | 50.7% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 2 | 1 | 373 | 373 | 1.60 | 8.62 | 50.2% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 2 | 8 | 668 | 668 | 5.97 | 51.66 | 77.1% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 2 | 16 | 688 | 688 | 14.08 | 98.39 | 82.9% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 2 | 32 | 722 | 722 | 28.63 | 175.31 | 84.2% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 2 | 64 | 715 | 715 | 57.53 | 351.81 | 84.0% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 4 | 1 | 336 | 336 | 2.01 | 7.44 | 57.9% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 4 | 8 | 1,039 | 1,039 | 5.04 | 24.99 | 138.0% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 4 | 16 | 1,065 | 1,065 | 11.08 | 45.48 | 141.9% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 4 | 32 | 1,042 | 1,042 | 24.07 | 93.51 | 144.1% | measured (2/2 runs) |
| RustFS | Mixed | 1MiB | 4 | 64 | 1,012 | 1,012 | 45.22 | 221.41 | 146.2% | measured (2/2 runs) |
| RustFS | Mixed | 16MiB | 1 | 1 | 20.96 | 335 | 23.89 | 263.88 | 36.7% | measured (2/2 runs) |
| RustFS | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 2 | 1 | 26.05 | 417 | 17.66 | 148.49 | 42.6% | measured (2/2 runs) |
| RustFS | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 4 | 1 | 34.30 | 549 | 18.15 | 91.35 | 64.9% | measured (2/2 runs) |
| RustFS | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| RustFS | Range GET | 4KiB | 1 | 1 | 3,053 | 11.92 | 0.31 | 0.50 | 70.5% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 1 | 8 | 5,117 | 19.99 | 1.06 | 10.08 | 99.6% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 1 | 16 | 5,375 | 20.99 | 2.53 | 11.58 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 1 | 32 | 5,180 | 20.23 | 5.68 | 14.56 | 99.9% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 1 | 64 | 5,045 | 19.71 | 12.18 | 23.73 | 100.3% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 2 | 1 | 5,402 | 21.10 | 0.17 | 0.31 | 75.2% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 2 | 8 | 10,520 | 41.09 | 0.66 | 2.14 | 139.1% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 2 | 16 | 10,632 | 41.53 | 1.29 | 4.55 | 137.6% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 2 | 32 | 10,200 | 39.85 | 2.64 | 9.72 | 136.3% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 2 | 64 | 9,805 | 38.30 | 5.26 | 20.84 | 134.6% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 4 | 1 | 2,695 | 10.53 | 0.37 | 0.60 | 76.2% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 4 | 8 | 5,422 | 21.18 | 1.24 | 4.41 | 156.6% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 4 | 16 | 5,369 | 20.97 | 2.47 | 9.93 | 155.3% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 4 | 32 | 5,280 | 20.63 | 4.91 | 20.10 | 153.1% | measured (2/2 runs) |
| RustFS | Range GET | 4KiB | 4 | 64 | 5,114 | 19.98 | 9.98 | 43.06 | 149.2% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 1 | 1 | 2,845 | 11.11 | 0.35 | 0.56 | 68.7% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 1 | 8 | 4,966 | 19.40 | 1.10 | 10.10 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 1 | 16 | 5,278 | 20.62 | 2.58 | 11.63 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 1 | 32 | 4,826 | 18.85 | 6.03 | 15.10 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 1 | 64 | 4,608 | 18.00 | 13.27 | 25.51 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 2 | 1 | 5,062 | 19.77 | 0.18 | 0.43 | 77.5% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 2 | 8 | 10,656 | 41.63 | 0.66 | 2.04 | 144.6% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 2 | 16 | 10,485 | 40.96 | 1.32 | 4.60 | 144.8% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 2 | 32 | 10,144 | 39.62 | 2.68 | 9.88 | 139.4% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 2 | 64 | 9,501 | 37.11 | 5.50 | 21.86 | 138.1% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 4 | 1 | 2,676 | 10.45 | 0.37 | 0.60 | 76.5% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 4 | 8 | 5,562 | 21.73 | 1.22 | 4.26 | 160.1% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 4 | 16 | 5,428 | 21.20 | 2.43 | 9.67 | 157.9% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 4 | 32 | 5,269 | 20.58 | 4.94 | 20.25 | 155.3% | measured (2/2 runs) |
| RustFS | Range GET | 16KiB | 4 | 64 | 5,086 | 19.87 | 10.00 | 43.11 | 150.9% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 1 | 1 | 3,010 | 11.76 | 0.31 | 0.50 | 71.5% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 1 | 8 | 4,800 | 18.75 | 1.16 | 10.16 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 1 | 16 | 4,810 | 18.79 | 2.85 | 11.85 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 1 | 32 | 4,706 | 18.38 | 6.19 | 15.15 | 99.9% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 1 | 64 | 4,607 | 18.00 | 13.38 | 25.06 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 2 | 1 | 4,788 | 18.70 | 0.19 | 0.46 | 79.5% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 2 | 8 | 10,529 | 41.13 | 0.67 | 2.11 | 152.1% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 2 | 16 | 10,610 | 41.45 | 1.32 | 4.46 | 148.0% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 2 | 32 | 10,082 | 39.38 | 2.68 | 10.06 | 148.2% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 2 | 64 | 9,478 | 37.02 | 5.50 | 20.93 | 144.5% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 4 | 1 | 2,576 | 10.06 | 0.38 | 0.66 | 77.5% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 4 | 8 | 5,468 | 21.36 | 1.22 | 4.41 | 166.3% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 4 | 16 | 5,381 | 21.02 | 2.45 | 9.63 | 165.2% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 4 | 32 | 5,300 | 20.71 | 4.92 | 19.91 | 163.6% | measured (2/2 runs) |
| RustFS | Range GET | 64KiB | 4 | 64 | 5,084 | 19.86 | 10.10 | 42.15 | 159.1% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 1 | 1 | 729 | 2.85 | 1.35 | 1.64 | 94.2% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 1 | 8 | 784 | 3.06 | 8.56 | 24.97 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 1 | 16 | 769 | 3.00 | 19.80 | 42.15 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 1 | 32 | 775 | 3.03 | 39.97 | 74.48 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 1 | 64 | 769 | 3.01 | 82.75 | 138.89 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 2 | 1 | 774 | 3.02 | 1.25 | 2.16 | 101.2% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 2 | 8 | 1,419 | 5.54 | 4.82 | 15.04 | 196.9% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 2 | 16 | 1,477 | 5.77 | 10.31 | 22.14 | 198.6% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 2 | 32 | 1,465 | 5.72 | 21.22 | 39.79 | 198.9% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 2 | 64 | 1,432 | 5.60 | 44.45 | 82.12 | 199.1% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 4 | 1 | 645 | 2.52 | 1.57 | 1.80 | 97.7% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 4 | 8 | 2,289 | 8.94 | 3.30 | 6.89 | 326.5% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 4 | 16 | 2,479 | 9.68 | 6.20 | 11.77 | 347.8% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 4 | 32 | 2,450 | 9.57 | 12.78 | 22.76 | 348.0% | measured (2/2 runs) |
| RustFS | Range GET | 1MiB | 4 | 64 | 2,390 | 9.34 | 26.51 | 45.78 | 348.7% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 1 | 1 | 751 | 2.93 | 1.32 | 1.59 | 90.8% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 1 | 8 | 819 | 3.20 | 8.06 | 24.91 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 1 | 16 | 804 | 3.14 | 18.97 | 40.38 | 99.7% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 1 | 32 | 802 | 3.13 | 39.23 | 71.03 | 100.1% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 1 | 64 | 783 | 3.06 | 80.49 | 139.18 | 99.8% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 2 | 1 | 825 | 3.22 | 1.18 | 2.02 | 96.3% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 2 | 8 | 1,529 | 5.97 | 4.54 | 13.69 | 196.7% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 2 | 16 | 1,516 | 5.92 | 10.17 | 21.52 | 198.5% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 2 | 32 | 1,494 | 5.84 | 21.08 | 38.92 | 198.9% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 2 | 64 | 1,467 | 5.73 | 43.14 | 78.07 | 198.9% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 4 | 1 | 670 | 2.62 | 1.50 | 1.77 | 90.8% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 4 | 8 | 2,384 | 9.31 | 3.14 | 6.86 | 323.0% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 4 | 16 | 2,609 | 10.19 | 5.92 | 11.36 | 345.4% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 4 | 32 | 2,575 | 10.06 | 12.21 | 21.85 | 346.9% | measured (2/2 runs) |
| RustFS | Range GET | 16MiB | 4 | 64 | 2,447 | 9.56 | 25.96 | 44.42 | 348.3% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 1 | 8 | 1,052 | 4.11 | 7.07 | 14.65 | 39.0% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 1 | 32 | 1,062 | 4.15 | 28.89 | 53.72 | 39.2% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 2 | 8 | 1,002 | 3.91 | 7.79 | 14.55 | 65.4% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 2 | 32 | 1,085 | 4.24 | 29.04 | 57.96 | 65.2% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 4 | 8 | 1,525 | 5.96 | 5.14 | 8.91 | 91.1% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 4 | 32 | 1,536 | 6.00 | 19.34 | 76.63 | 86.0% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 1 | 8 | 879 | 13.73 | 8.43 | 17.17 | 39.2% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 1 | 32 | 896 | 14.01 | 32.51 | 114.47 | 38.5% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 2 | 8 | 917 | 14.33 | 8.57 | 14.97 | 67.3% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 2 | 32 | 1,055 | 16.48 | 29.62 | 62.44 | 65.5% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 4 | 8 | 1,336 | 20.87 | 5.85 | 10.18 | 92.9% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 4 | 32 | 1,529 | 23.89 | 20.12 | 42.12 | 89.4% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 1 | 8 | 580 | 36.22 | 13.14 | 25.56 | 39.1% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 1 | 32 | 586 | 36.63 | 53.20 | 101.19 | 39.7% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 2 | 8 | 646 | 40.35 | 12.23 | 20.61 | 70.1% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 2 | 32 | 655 | 40.94 | 47.72 | 94.37 | 69.0% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 4 | 8 | 913 | 57.04 | 8.62 | 14.15 | 100.2% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 4 | 32 | 914 | 57.10 | 32.43 | 111.10 | 98.2% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 1 | 8 | 85.27 | 85.27 | 95.72 | 141.15 | 39.5% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 1 | 32 | 91.33 | 91.33 | 335.16 | 563.10 | 40.9% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 2 | 8 | 116 | 116 | 68.55 | 103.21 | 75.7% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 2 | 32 | 121 | 121 | 247.54 | 501.16 | 78.1% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 4 | 8 | 192 | 192 | 41.16 | 62.02 | 115.8% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 4 | 32 | 210 | 210 | 144.77 | 302.05 | 122.2% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 1 | 8 | 6.05 | 96.76 | 1312.74 | 1444.36 | 56.2% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 1 | 32 | 5.86 | 93.75 | 5421.55 | 5460.75 | 63.5% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 2 | 8 | 8.02 | 128 | 977.23 | 1141.00 | 103.9% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 2 | 32 | 7.87 | 126 | 3967.69 | 4133.39 | 112.0% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 4 | 8 | 15.22 | 244 | 520.58 | 617.58 | 163.8% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 4 | 32 | 14.94 | 239 | 1975.92 | 2734.66 | 185.0% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 1 | 8 | 1.46 | 93.52 | 5474.93 | 5479.53 | 64.2% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 1 | 32 | 1.43 | 91.63 | 22322.53 | 22354.84 | 87.2% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 2 | 8 | 1.94 | 124 | 4201.34 | 4242.91 | 114.4% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 2 | 32 | 1.92 | 123 | 16578.40 | 16628.70 | 164.0% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 4 | 8 | 3.68 | 235 | 2173.70 | 2387.17 | 192.8% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 4 | 32 | 3.72 | 238 | 8557.25 | 8600.80 | 238.7% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 1 | 8 | 0.38 | 96.42 | 21194.24 | 21243.77 | 87.3% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 2 | 8 | 0.49 | 126 | 16134.48 | 16233.19 | 164.4% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 4 | 8 | 0.94 | 241 | 8436.57 | 8484.68 | 237.3% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 4KiB | 1 | 8 | 196 | 0.77 | 41.00 | 44.20 | 8.6% | measured (2/2 runs) |
| Garage | GET | 4KiB | 1 | 32 | 777 | 3.04 | 41.00 | 55.49 | 20.1% | measured (2/2 runs) |
| Garage | GET | 4KiB | 2 | 8 | 197 | 0.77 | 41.00 | 42.30 | 14.4% | measured (2/2 runs) |
| Garage | GET | 4KiB | 2 | 32 | 777 | 3.03 | 41.00 | 44.20 | 33.6% | measured (2/2 runs) |
| Garage | GET | 4KiB | 4 | 8 | 197 | 0.77 | 41.00 | 42.08 | 14.0% | measured (2/2 runs) |
| Garage | GET | 4KiB | 4 | 32 | 778 | 3.04 | 41.01 | 43.78 | 32.4% | measured (2/2 runs) |
| Garage | GET | 16KiB | 1 | 8 | 196 | 3.07 | 41.00 | 54.54 | 10.1% | measured (2/2 runs) |
| Garage | GET | 16KiB | 1 | 32 | 772 | 12.07 | 41.00 | 58.82 | 22.3% | measured (2/2 runs) |
| Garage | GET | 16KiB | 2 | 8 | 197 | 3.08 | 41.00 | 42.50 | 16.5% | measured (2/2 runs) |
| Garage | GET | 16KiB | 2 | 32 | 777 | 12.14 | 41.00 | 44.49 | 35.2% | measured (2/2 runs) |
| Garage | GET | 16KiB | 4 | 8 | 197 | 3.08 | 41.00 | 42.82 | 16.4% | measured (2/2 runs) |
| Garage | GET | 16KiB | 4 | 32 | 777 | 12.14 | 41.01 | 45.90 | 35.6% | measured (2/2 runs) |
| Garage | GET | 64KiB | 1 | 8 | 1,050 | 65.60 | 7.74 | 14.24 | 43.2% | measured (2/2 runs) |
| Garage | GET | 64KiB | 1 | 32 | 1,060 | 66.28 | 30.28 | 45.67 | 44.2% | measured (2/2 runs) |
| Garage | GET | 64KiB | 2 | 8 | 1,238 | 77.38 | 6.41 | 9.74 | 79.3% | measured (2/2 runs) |
| Garage | GET | 64KiB | 2 | 32 | 1,215 | 75.94 | 26.27 | 35.61 | 79.3% | measured (2/2 runs) |
| Garage | GET | 64KiB | 4 | 8 | 1,706 | 107 | 4.50 | 6.88 | 109.3% | measured (2/2 runs) |
| Garage | GET | 64KiB | 4 | 32 | 1,749 | 109 | 18.34 | 26.91 | 111.2% | measured (2/2 runs) |
| Garage | GET | 1MiB | 1 | 8 | 303 | 303 | 27.45 | 53.58 | 61.1% | measured (2/2 runs) |
| Garage | GET | 1MiB | 1 | 32 | 302 | 302 | 103.23 | 208.13 | 61.3% | measured (2/2 runs) |
| Garage | GET | 1MiB | 2 | 8 | 371 | 371 | 21.42 | 33.88 | 108.8% | measured (2/2 runs) |
| Garage | GET | 1MiB | 2 | 32 | 369 | 369 | 85.45 | 118.15 | 109.4% | measured (2/2 runs) |
| Garage | GET | 1MiB | 4 | 8 | 562 | 562 | 14.10 | 20.54 | 147.4% | measured (2/2 runs) |
| Garage | GET | 1MiB | 4 | 32 | 567 | 567 | 56.07 | 76.18 | 147.9% | measured (2/2 runs) |
| Garage | GET | 16MiB | 1 | 8 | 17.58 | 281 | 455.26 | 693.71 | 60.0% | measured (2/2 runs) |
| Garage | GET | 16MiB | 1 | 32 | 17.26 | 276 | 1809.76 | 2192.37 | 75.0% | measured (2/2 runs) |
| Garage | GET | 16MiB | 2 | 8 | 20.66 | 331 | 382.06 | 447.52 | 107.3% | measured (2/2 runs) |
| Garage | GET | 16MiB | 2 | 32 | 22.25 | 356 | 1410.76 | 1550.18 | 138.1% | measured (2/2 runs) |
| Garage | GET | 16MiB | 4 | 8 | 36.63 | 586 | 215.96 | 242.85 | 155.4% | measured (2/2 runs) |
| Garage | GET | 16MiB | 4 | 32 | 37.77 | 604 | 839.12 | 905.92 | 192.7% | measured (2/2 runs) |
| Garage | GET | 64MiB | 1 | 8 | 4.76 | 305 | 1552.26 | 2119.94 | 78.8% | measured (2/2 runs) |
| Garage | GET | 64MiB | 1 | 32 | 4.89 | 313 | 6385.62 | 6555.65 | 90.4% | measured (2/2 runs) |
| Garage | GET | 64MiB | 2 | 8 | 5.84 | 374 | 1359.20 | 1443.21 | 142.8% | measured (2/2 runs) |
| Garage | GET | 64MiB | 2 | 32 | 6.20 | 397 | 5115.11 | 5157.68 | 169.5% | measured (2/2 runs) |
| Garage | GET | 64MiB | 4 | 8 | 9.61 | 615 | 827.46 | 878.48 | 201.2% | measured (2/2 runs) |
| Garage | GET | 64MiB | 4 | 32 | 6.84 | 438 | 3180.25 | 4658.72 | 256.2% | measured (2/2 runs) |
| Garage | GET | 256MiB | 1 | 8 | 1.26 | 322 | 6307.75 | 6494.07 | 90.6% | measured (2/2 runs) |
| Garage | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 2 | 8 | 1.53 | 391 | 5229.14 | 5317.41 | 173.5% | measured (2/2 runs) |
| Garage | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 4 | 8 | 2.51 | 642 | 3177.48 | 3244.84 | 255.2% | measured (2/2 runs) |
| Garage | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | Mixed | 4KiB | 1 | 1 | 30.47 | 0.12 | 40.98 | 41.99 | 6.8% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 1 | 8 | 244 | 0.95 | 40.99 | 44.12 | 11.8% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 1 | 16 | 482 | 1.88 | 40.99 | 47.54 | 17.3% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 1 | 32 | 947 | 3.70 | 40.99 | 55.92 | 29.4% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 1 | 64 | 1,610 | 6.29 | 45.48 | 70.15 | 41.5% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 2 | 1 | 30.58 | 0.12 | 40.98 | 41.24 | 8.8% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 2 | 8 | 245 | 0.96 | 40.99 | 42.15 | 12.7% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 2 | 16 | 483 | 1.89 | 40.99 | 43.08 | 19.1% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 2 | 32 | 962 | 3.76 | 40.99 | 43.60 | 33.0% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 2 | 64 | 1,895 | 7.40 | 40.99 | 45.43 | 56.7% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 4 | 1 | 30.41 | 0.12 | 41.02 | 41.98 | 10.6% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 4 | 8 | 245 | 0.96 | 40.99 | 42.08 | 16.4% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 4 | 16 | 481 | 1.88 | 40.99 | 42.98 | 23.5% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 4 | 32 | 962 | 3.76 | 40.99 | 43.95 | 40.7% | measured (2/2 runs) |
| Garage | Mixed | 4KiB | 4 | 64 | 1,897 | 7.41 | 41.00 | 43.85 | 74.8% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 1 | 1 | 28.85 | 0.45 | 40.98 | 41.80 | 7.6% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 1 | 8 | 246 | 3.85 | 40.99 | 44.43 | 13.3% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 1 | 16 | 480 | 7.51 | 40.99 | 49.53 | 18.9% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 1 | 32 | 946 | 14.78 | 40.99 | 56.96 | 30.0% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 1 | 64 | 1,470 | 22.97 | 48.01 | 73.96 | 41.9% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 2 | 1 | 30.50 | 0.48 | 40.97 | 41.63 | 9.4% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 2 | 8 | 245 | 3.83 | 40.99 | 42.14 | 14.4% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 2 | 16 | 481 | 7.52 | 40.99 | 42.91 | 21.2% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 2 | 32 | 960 | 15.00 | 40.99 | 43.10 | 35.6% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 2 | 64 | 1,894 | 29.59 | 41.00 | 43.50 | 63.0% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 4 | 1 | 28.80 | 0.45 | 40.98 | 41.88 | 11.4% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 4 | 8 | 246 | 3.85 | 40.99 | 42.19 | 18.2% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 4 | 16 | 481 | 7.52 | 40.99 | 42.98 | 27.4% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 4 | 32 | 960 | 14.99 | 41.00 | 43.17 | 44.4% | measured (2/2 runs) |
| Garage | Mixed | 16KiB | 4 | 64 | 1,898 | 29.66 | 41.00 | 43.86 | 81.3% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 1 | 1 | 820 | 51.28 | 0.99 | 2.30 | 42.1% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 1 | 8 | 933 | 58.34 | 7.81 | 18.97 | 43.7% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 1 | 16 | 941 | 58.79 | 15.20 | 39.97 | 44.1% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 1 | 32 | 933 | 58.30 | 27.14 | 101.73 | 44.1% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 1 | 64 | 954 | 59.62 | 50.61 | 219.09 | 44.3% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 2 | 1 | 932 | 58.22 | 0.91 | 2.16 | 52.1% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 2 | 8 | 1,596 | 99.77 | 4.88 | 8.61 | 77.6% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 2 | 16 | 1,677 | 105 | 9.47 | 15.59 | 77.7% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 2 | 32 | 1,656 | 104 | 20.02 | 30.26 | 78.1% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 2 | 64 | 1,655 | 103 | 42.99 | 69.18 | 77.5% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 4 | 1 | 875 | 54.70 | 1.02 | 1.81 | 55.9% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 4 | 8 | 2,041 | 128 | 3.78 | 6.82 | 115.6% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 4 | 16 | 2,125 | 133 | 7.34 | 13.25 | 115.1% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 4 | 32 | 2,139 | 134 | 14.61 | 29.06 | 115.5% | measured (2/2 runs) |
| Garage | Mixed | 64KiB | 4 | 64 | 2,149 | 134 | 31.89 | 43.81 | 113.3% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 1 | 1 | 190 | 190 | 3.37 | 12.85 | 61.6% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 1 | 8 | 194 | 194 | 33.17 | 102.76 | 61.3% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 1 | 16 | 199 | 199 | 62.66 | 208.07 | 61.3% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 1 | 32 | 211 | 211 | 97.66 | 526.79 | 60.7% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 1 | 64 | 204 | 204 | 181.49 | 1149.75 | 61.5% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 2 | 1 | 266 | 266 | 2.60 | 8.80 | 70.1% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 2 | 8 | 388 | 388 | 19.87 | 42.38 | 99.5% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 2 | 16 | 397 | 397 | 39.26 | 72.72 | 99.4% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 2 | 32 | 408 | 408 | 77.38 | 127.22 | 99.7% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 2 | 64 | 400 | 400 | 171.24 | 244.57 | 102.0% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 4 | 1 | 243 | 243 | 3.15 | 8.72 | 73.7% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 4 | 8 | 529 | 529 | 13.85 | 27.21 | 147.3% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 4 | 16 | 536 | 536 | 28.58 | 50.84 | 148.1% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 4 | 32 | 539 | 539 | 58.02 | 87.65 | 147.3% | measured (2/2 runs) |
| Garage | Mixed | 1MiB | 4 | 64 | 556 | 556 | 123.44 | 166.89 | 149.6% | measured (2/2 runs) |
| Garage | Mixed | 16MiB | 1 | 1 | 12.72 | 204 | 61.69 | 189.49 | 58.7% | measured (2/2 runs) |
| Garage | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 2 | 1 | 18.05 | 289 | 45.60 | 113.95 | 72.0% | measured (2/2 runs) |
| Garage | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 4 | 1 | 22.47 | 360 | 36.43 | 97.83 | 93.8% | measured (2/2 runs) |
| Garage | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| Garage | Range GET | 4KiB | 1 | 1 | 24.87 | 0.10 | 40.98 | 41.59 | 1.7% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 1 | 8 | 198 | 0.77 | 40.99 | 42.39 | 10.6% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 1 | 16 | 394 | 1.54 | 41.00 | 44.94 | 20.0% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 1 | 32 | 782 | 3.05 | 41.00 | 48.43 | 37.7% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 1 | 64 | 1,537 | 6.01 | 41.00 | 67.34 | 74.7% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 2 | 1 | 24.87 | 0.10 | 40.98 | 41.75 | 2.5% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 2 | 8 | 198 | 0.77 | 41.00 | 42.16 | 12.3% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 2 | 16 | 393 | 1.54 | 41.02 | 42.70 | 21.4% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 2 | 32 | 785 | 3.07 | 41.02 | 42.99 | 42.9% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 2 | 64 | 1,549 | 6.05 | 41.04 | 42.99 | 79.1% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 4 | 1 | 24.78 | 0.10 | 41.02 | 41.95 | 2.5% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 4 | 8 | 197 | 0.77 | 41.04 | 42.43 | 13.3% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 4 | 16 | 392 | 1.53 | 41.07 | 42.71 | 24.5% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 4 | 32 | 779 | 3.04 | 41.10 | 43.71 | 47.3% | measured (2/2 runs) |
| Garage | Range GET | 4KiB | 4 | 64 | 1,543 | 6.03 | 41.18 | 43.93 | 90.7% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 1 | 1 | 24.88 | 0.10 | 40.98 | 41.11 | 1.7% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 1 | 8 | 198 | 0.77 | 40.99 | 42.80 | 11.6% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 1 | 16 | 394 | 1.54 | 40.99 | 45.44 | 22.4% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 1 | 32 | 778 | 3.04 | 41.00 | 52.00 | 42.1% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 1 | 64 | 1,534 | 5.99 | 41.00 | 68.46 | 82.3% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 2 | 1 | 24.86 | 0.10 | 40.99 | 41.71 | 2.7% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 2 | 8 | 198 | 0.77 | 41.01 | 42.15 | 12.3% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 2 | 16 | 393 | 1.53 | 41.01 | 43.27 | 24.3% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 2 | 32 | 784 | 3.06 | 41.03 | 42.88 | 45.1% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 2 | 64 | 1,553 | 6.07 | 41.01 | 43.07 | 88.7% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 4 | 1 | 24.68 | 0.10 | 41.15 | 42.06 | 2.7% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 4 | 8 | 197 | 0.77 | 41.03 | 42.36 | 15.2% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 4 | 16 | 392 | 1.53 | 41.05 | 43.03 | 27.9% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 4 | 32 | 777 | 3.04 | 41.09 | 44.01 | 52.5% | measured (2/2 runs) |
| Garage | Range GET | 16KiB | 4 | 64 | 1,543 | 6.03 | 41.13 | 43.26 | 103.4% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 1 | 1 | 24.88 | 0.10 | 40.97 | 41.08 | 2.7% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 1 | 8 | 196 | 0.76 | 40.99 | 67.67 | 16.5% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 1 | 16 | 393 | 1.53 | 40.99 | 47.26 | 31.2% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 1 | 32 | 774 | 3.02 | 40.99 | 57.18 | 59.4% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 1 | 64 | 1,305 | 5.10 | 48.20 | 72.57 | 98.1% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 2 | 1 | 24.86 | 0.10 | 40.98 | 41.57 | 3.0% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 2 | 8 | 198 | 0.77 | 41.00 | 42.09 | 17.3% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 2 | 16 | 393 | 1.54 | 41.00 | 43.25 | 32.5% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 2 | 32 | 782 | 3.05 | 41.01 | 42.98 | 63.7% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 2 | 64 | 1,548 | 6.05 | 41.00 | 43.80 | 121.8% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 4 | 1 | 24.75 | 0.10 | 40.99 | 42.12 | 3.7% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 4 | 8 | 197 | 0.77 | 41.02 | 42.36 | 20.2% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 4 | 16 | 392 | 1.53 | 41.05 | 42.84 | 38.3% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 4 | 32 | 776 | 3.03 | 41.09 | 43.16 | 75.0% | measured (2/2 runs) |
| Garage | Range GET | 64KiB | 4 | 64 | 1,543 | 6.03 | 41.10 | 43.78 | 145.5% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 1 | 1 | 24.85 | 0.10 | 40.98 | 41.12 | 6.5% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 1 | 8 | 195 | 0.76 | 40.99 | 55.74 | 43.6% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 1 | 16 | 385 | 1.50 | 40.99 | 57.72 | 82.4% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 1 | 32 | 446 | 1.74 | 69.84 | 107.85 | 98.3% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 1 | 64 | 460 | 1.80 | 135.66 | 200.55 | 99.6% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 2 | 1 | 24.83 | 0.10 | 40.99 | 41.56 | 6.2% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 2 | 8 | 197 | 0.77 | 41.00 | 42.95 | 43.3% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 2 | 16 | 388 | 1.52 | 41.00 | 44.76 | 84.9% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 2 | 32 | 761 | 2.97 | 41.07 | 49.44 | 168.7% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 2 | 64 | 808 | 3.16 | 78.53 | 92.74 | 181.8% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 4 | 1 | 24.71 | 0.10 | 41.02 | 42.14 | 7.4% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 4 | 8 | 196 | 0.77 | 41.02 | 42.89 | 52.5% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 4 | 16 | 388 | 1.52 | 41.01 | 43.50 | 96.8% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 4 | 32 | 769 | 3.01 | 41.04 | 45.87 | 188.7% | measured (2/2 runs) |
| Garage | Range GET | 1MiB | 4 | 64 | 1,102 | 4.31 | 57.77 | 68.10 | 285.1% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 1 | 1 | 24.70 | 0.10 | 40.98 | 41.06 | 6.3% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 1 | 8 | 195 | 0.76 | 40.99 | 47.42 | 42.2% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 1 | 16 | 387 | 1.51 | 40.99 | 48.85 | 78.8% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 1 | 32 | 470 | 1.83 | 68.32 | 94.10 | 99.3% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 1 | 64 | 463 | 1.81 | 134.73 | 194.30 | 99.9% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 2 | 1 | 24.69 | 0.10 | 40.99 | 41.48 | 6.1% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 2 | 8 | 195 | 0.76 | 41.00 | 43.18 | 43.1% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 2 | 16 | 389 | 1.52 | 41.00 | 44.51 | 85.5% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 2 | 32 | 768 | 3.00 | 41.02 | 47.91 | 168.9% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 2 | 64 | 798 | 3.12 | 79.50 | 101.66 | 182.3% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 4 | 1 | 24.50 | 0.10 | 41.10 | 42.11 | 7.6% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 4 | 8 | 195 | 0.76 | 41.00 | 42.50 | 50.3% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 4 | 16 | 388 | 1.52 | 41.01 | 43.47 | 96.2% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 4 | 32 | 773 | 3.02 | 41.01 | 43.88 | 187.8% | measured (2/2 runs) |
| Garage | Range GET | 16MiB | 4 | 64 | 1,101 | 4.30 | 57.85 | 68.93 | 285.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 1 | 8 | 1,479 | 5.78 | 5.28 | 9.62 | 39.3% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 1 | 32 | 1,844 | 7.20 | 16.87 | 35.09 | 39.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 2 | 8 | 1,736 | 6.78 | 4.48 | 8.44 | 76.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 2 | 32 | 2,076 | 8.11 | 15.11 | 28.42 | 77.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 4 | 8 | 3,363 | 13.14 | 2.17 | 5.80 | 111.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 4 | 32 | 3,928 | 15.34 | 7.62 | 18.86 | 117.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 1 | 8 | 1,295 | 20.24 | 5.98 | 11.36 | 39.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 1 | 32 | 1,594 | 24.90 | 19.26 | 53.62 | 39.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 2 | 8 | 1,644 | 25.68 | 4.68 | 9.51 | 75.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 2 | 32 | 1,729 | 27.02 | 17.67 | 34.93 | 77.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 4 | 8 | 3,086 | 48.21 | 2.39 | 6.00 | 112.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 4 | 32 | 3,473 | 54.27 | 8.65 | 20.52 | 117.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 1 | 8 | 900 | 56.23 | 8.79 | 14.23 | 39.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 1 | 32 | 997 | 62.28 | 31.47 | 52.34 | 39.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 2 | 8 | 1,218 | 76.15 | 6.46 | 10.87 | 77.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 2 | 32 | 1,277 | 79.81 | 24.46 | 41.34 | 77.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 4 | 8 | 2,168 | 136 | 3.43 | 8.08 | 114.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 4 | 32 | 2,412 | 151 | 12.65 | 27.31 | 121.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 1 | 8 | 120 | 120 | 66.57 | 82.43 | 39.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 1 | 32 | 119 | 119 | 262.85 | 357.30 | 40.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 2 | 8 | 181 | 181 | 43.29 | 86.88 | 78.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 2 | 32 | 180 | 180 | 146.67 | 819.61 | 80.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 4 | 8 | 279 | 279 | 20.00 | 529.19 | 106.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 4 | 32 | 274 | 274 | 83.14 | 661.53 | 111.5% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 1 | 8 | 6.73 | 108 | 1149.61 | 1648.60 | 53.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 1 | 32 | 6.70 | 107 | 4772.15 | 4775.19 | 60.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 2 | 8 | 11.14 | 178 | 651.41 | 1487.12 | 102.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 2 | 32 | 11.10 | 178 | 2704.58 | 4156.30 | 113.5% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 4 | 8 | 18.02 | 288 | 345.20 | 1152.63 | 155.5% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 4 | 32 | 19.01 | 304 | 1465.16 | 2707.40 | 171.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 1 | 8 | 1.47 | 93.88 | 5452.92 | 5454.84 | 63.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 1 | 32 | 1.43 | 91.83 | 22094.89 | 22311.52 | 76.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 2 | 8 | 2.57 | 165 | 3296.30 | 4740.16 | 121.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 2 | 32 | 2.40 | 154 | 13147.41 | 13319.39 | 153.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 4 | 8 | 5.33 | 341 | 1450.43 | 2103.07 | 206.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 4 | 32 | 3.16 | 202 | 9180.65 | 10135.60 | 175.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 1 | 8 | 0.45 | 114 | 17902.59 | 17917.44 | 84.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 2 | 8 | 0.70 | 179 | 11374.54 | 11423.52 | 156.5% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 4 | 8 | 1.28 | 329 | 5955.59 | 6713.72 | 242.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 4KiB | 1 | 8 | 2,951 | 11.53 | 2.64 | 4.73 | 40.8% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 1 | 32 | 3,802 | 14.85 | 8.28 | 16.91 | 40.8% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 2 | 8 | 3,752 | 14.66 | 2.07 | 4.17 | 79.0% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 2 | 32 | 4,169 | 16.28 | 7.49 | 15.00 | 79.9% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 4 | 8 | 6,083 | 23.76 | 1.20 | 3.74 | 95.4% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 4 | 32 | 7,760 | 30.31 | 3.77 | 10.71 | 106.9% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 1 | 8 | 2,946 | 46.03 | 2.63 | 5.21 | 41.1% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 1 | 32 | 3,733 | 58.33 | 8.34 | 18.88 | 41.9% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 2 | 8 | 3,615 | 56.48 | 2.13 | 4.61 | 79.6% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 2 | 32 | 3,982 | 62.22 | 7.78 | 16.52 | 80.0% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 4 | 8 | 6,488 | 101 | 1.12 | 3.48 | 104.0% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 4 | 32 | 7,447 | 116 | 3.89 | 11.11 | 107.1% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 1 | 8 | 2,617 | 164 | 2.89 | 6.70 | 42.2% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 1 | 32 | 3,258 | 204 | 9.48 | 20.74 | 42.0% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 2 | 8 | 3,217 | 201 | 2.35 | 5.48 | 82.1% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 2 | 32 | 3,571 | 223 | 8.67 | 18.34 | 82.3% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 4 | 8 | 5,697 | 356 | 1.27 | 3.77 | 108.5% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 4 | 32 | 6,426 | 402 | 4.53 | 12.92 | 111.1% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 1 | 8 | 978 | 978 | 8.06 | 13.76 | 57.1% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 1 | 32 | 963 | 963 | 32.89 | 51.26 | 57.6% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 2 | 8 | 1,295 | 1,295 | 5.96 | 11.36 | 103.0% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 2 | 32 | 1,338 | 1,338 | 23.27 | 44.17 | 104.4% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 4 | 8 | 2,016 | 2,016 | 3.66 | 9.53 | 127.2% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 4 | 32 | 2,085 | 2,085 | 14.50 | 33.61 | 136.2% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 1 | 8 | 83.59 | 1,337 | 95.13 | 142.27 | 57.6% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 1 | 32 | 88.26 | 1,412 | 356.26 | 593.65 | 70.0% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 2 | 8 | 128 | 2,049 | 60.20 | 114.49 | 108.0% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 2 | 32 | 124 | 1,989 | 246.23 | 600.35 | 129.6% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 4 | 8 | 176 | 2,812 | 44.48 | 78.87 | 148.5% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 4 | 32 | 168 | 2,686 | 184.21 | 343.80 | 177.9% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 1 | 8 | 20.28 | 1,298 | 391.39 | 530.10 | 71.7% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 1 | 32 | 9.96 | 638 | 3098.53 | 4459.44 | 74.4% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 2 | 8 | 29.71 | 1,901 | 262.02 | 402.26 | 132.5% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 2 | 32 | 27.58 | 1,765 | 1092.81 | 2083.94 | 163.8% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 4 | 8 | 37.63 | 2,409 | 207.86 | 322.07 | 178.5% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 4 | 32 | 23.26 | 1,488 | 813.95 | 1846.01 | 220.9% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 1 | 8 | 4.70 | 1,203 | 1676.32 | 1840.74 | 87.9% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 2 | 8 | 7.22 | 1,848 | 1094.53 | 1265.68 | 168.9% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 4 | 8 | 9.58 | 2,451 | 828.96 | 984.22 | 226.4% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | Mixed | 4KiB | 1 | 1 | 1,749 | 6.83 | 0.48 | 1.06 | 35.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 1 | 8 | 2,332 | 9.11 | 2.92 | 7.06 | 41.1% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 1 | 16 | 2,578 | 10.07 | 5.37 | 11.20 | 41.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 1 | 32 | 2,651 | 10.36 | 10.28 | 28.67 | 40.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 1 | 64 | 2,797 | 10.93 | 19.46 | 51.96 | 40.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 2 | 1 | 2,051 | 8.01 | 0.41 | 0.97 | 44.9% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 2 | 8 | 6,232 | 24.34 | 1.11 | 3.37 | 77.3% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 2 | 16 | 6,512 | 25.44 | 2.15 | 6.34 | 77.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 2 | 32 | 7,030 | 27.46 | 4.04 | 10.81 | 78.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 2 | 64 | 6,944 | 27.13 | 8.16 | 21.93 | 78.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 4 | 1 | 1,527 | 5.96 | 0.56 | 1.15 | 53.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 4 | 8 | 6,080 | 23.75 | 1.15 | 3.74 | 105.1% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 4 | 16 | 6,921 | 27.03 | 2.09 | 5.91 | 108.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 4 | 32 | 7,462 | 29.15 | 3.88 | 11.09 | 110.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 4KiB | 4 | 64 | 7,870 | 30.74 | 7.33 | 22.49 | 113.1% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 1 | 1 | 1,721 | 26.89 | 0.47 | 1.14 | 35.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 1 | 8 | 2,213 | 34.58 | 3.08 | 7.02 | 41.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 1 | 16 | 2,336 | 36.50 | 5.82 | 16.89 | 41.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 1 | 32 | 2,454 | 38.35 | 10.88 | 36.44 | 41.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 1 | 64 | 2,576 | 40.25 | 20.85 | 54.85 | 41.1% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 2 | 1 | 2,112 | 33.00 | 0.38 | 0.94 | 46.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 2 | 8 | 5,814 | 90.85 | 1.18 | 3.69 | 77.4% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 2 | 16 | 6,185 | 96.64 | 2.27 | 6.39 | 78.5% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 2 | 32 | 6,287 | 98.24 | 4.48 | 12.76 | 79.3% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 2 | 64 | 6,340 | 99.07 | 8.96 | 23.05 | 80.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 4 | 1 | 1,509 | 23.57 | 0.56 | 1.18 | 53.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 4 | 8 | 5,640 | 88.12 | 1.23 | 3.93 | 106.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 4 | 16 | 6,310 | 98.59 | 2.29 | 6.50 | 110.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 4 | 32 | 6,750 | 105 | 4.25 | 11.95 | 113.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16KiB | 4 | 64 | 7,152 | 112 | 8.02 | 23.78 | 114.9% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 1 | 1 | 1,413 | 88.31 | 0.52 | 1.64 | 37.4% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 1 | 8 | 1,772 | 111 | 3.84 | 9.51 | 42.4% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 1 | 16 | 1,818 | 114 | 7.41 | 21.13 | 42.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 1 | 32 | 1,886 | 118 | 14.45 | 38.17 | 42.5% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 1 | 64 | 1,939 | 121 | 28.18 | 73.72 | 42.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 2 | 1 | 1,757 | 110 | 0.42 | 1.36 | 47.5% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 2 | 8 | 4,450 | 278 | 1.51 | 4.81 | 79.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 2 | 16 | 4,577 | 286 | 3.01 | 9.01 | 79.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 2 | 32 | 4,621 | 289 | 6.11 | 16.71 | 80.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 2 | 64 | 4,245 | 265 | 13.24 | 38.37 | 80.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 4 | 1 | 1,264 | 78.97 | 0.62 | 1.59 | 55.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 4 | 8 | 4,438 | 277 | 1.53 | 5.00 | 111.7% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 4 | 16 | 4,866 | 304 | 2.96 | 8.64 | 116.3% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 4 | 32 | 5,169 | 323 | 5.54 | 16.10 | 118.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 64KiB | 4 | 64 | 5,338 | 334 | 10.58 | 31.37 | 120.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 1 | 1 | 351 | 351 | 1.25 | 9.52 | 56.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 1 | 8 | 391 | 391 | 17.25 | 55.03 | 51.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 1 | 16 | 382 | 382 | 35.11 | 96.04 | 57.4% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 1 | 32 | 332 | 332 | 70.78 | 177.01 | 54.5% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 1 | 64 | 392 | 392 | 141.39 | 325.71 | 54.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 2 | 1 | 435 | 435 | 0.98 | 7.98 | 58.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 2 | 8 | 855 | 855 | 7.25 | 30.37 | 98.5% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 2 | 16 | 849 | 849 | 15.56 | 55.57 | 91.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 2 | 32 | 734 | 734 | 30.48 | 113.89 | 93.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 2 | 64 | 857 | 857 | 51.43 | 372.51 | 99.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 4 | 1 | 375 | 375 | 1.26 | 8.98 | 64.6% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 4 | 8 | 1,091 | 1,091 | 5.06 | 24.71 | 147.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 4 | 16 | 1,094 | 1,094 | 11.15 | 51.78 | 140.9% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 4 | 32 | 1,056 | 1,056 | 18.10 | 165.04 | 148.8% | measured (2/2 runs) |
| SeaweedFS | Mixed | 1MiB | 4 | 64 | 1,057 | 1,057 | 24.36 | 455.93 | 151.2% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16MiB | 1 | 1 | 30.56 | 489 | 12.91 | 148.41 | 57.0% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 2 | 1 | 52.48 | 840 | 7.48 | 76.12 | 87.1% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 4 | 1 | 45.10 | 722 | 8.91 | 83.95 | 104.4% | measured (2/2 runs) |
| SeaweedFS | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| SeaweedFS | Range GET | 4KiB | 1 | 1 | 2,325 | 9.08 | 0.41 | 0.53 | 78.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 1 | 8 | 3,523 | 13.76 | 2.23 | 3.48 | 100.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 1 | 16 | 3,672 | 14.34 | 4.23 | 8.33 | 99.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 1 | 32 | 4,053 | 15.83 | 7.66 | 16.15 | 100.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 1 | 64 | 4,434 | 17.32 | 14.11 | 26.95 | 99.5% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 2 | 1 | 2,795 | 10.92 | 0.35 | 0.63 | 108.5% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 2 | 8 | 8,910 | 34.80 | 0.84 | 2.06 | 196.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 2 | 16 | 9,467 | 36.98 | 1.59 | 3.84 | 198.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 2 | 32 | 9,355 | 36.54 | 3.14 | 8.00 | 197.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 2 | 64 | 9,764 | 38.14 | 6.07 | 15.76 | 197.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 4 | 1 | 1,901 | 7.43 | 0.52 | 0.62 | 114.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 4 | 8 | 4,981 | 19.46 | 1.42 | 4.19 | 203.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 4 | 16 | 5,213 | 20.36 | 2.68 | 8.65 | 206.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 4 | 32 | 5,148 | 20.11 | 5.33 | 19.06 | 208.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 4KiB | 4 | 64 | 5,002 | 19.54 | 10.79 | 39.67 | 204.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 1 | 1 | 2,225 | 8.69 | 0.42 | 0.54 | 78.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 1 | 8 | 3,153 | 12.32 | 2.50 | 4.10 | 99.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 1 | 16 | 3,266 | 12.76 | 4.75 | 9.57 | 100.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 1 | 32 | 3,498 | 13.66 | 8.98 | 16.64 | 99.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 1 | 64 | 3,501 | 13.67 | 17.72 | 37.18 | 100.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 2 | 1 | 2,759 | 10.78 | 0.36 | 0.60 | 109.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 2 | 8 | 8,542 | 33.37 | 0.88 | 2.13 | 195.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 2 | 16 | 9,049 | 35.35 | 1.67 | 4.10 | 198.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 2 | 32 | 9,197 | 35.93 | 3.26 | 7.97 | 198.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 2 | 64 | 9,227 | 36.04 | 6.46 | 16.30 | 198.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 4 | 1 | 1,903 | 7.43 | 0.52 | 0.62 | 113.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 4 | 8 | 5,091 | 19.89 | 1.39 | 4.13 | 203.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 4 | 16 | 5,103 | 19.94 | 2.73 | 9.13 | 206.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 4 | 32 | 5,165 | 20.17 | 5.31 | 18.73 | 207.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16KiB | 4 | 64 | 5,078 | 19.84 | 10.67 | 38.77 | 205.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 1 | 1 | 2,150 | 8.40 | 0.44 | 0.58 | 78.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 1 | 8 | 3,060 | 11.95 | 2.57 | 4.09 | 99.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 1 | 16 | 3,252 | 12.70 | 4.85 | 8.30 | 100.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 1 | 32 | 3,251 | 12.70 | 9.49 | 21.81 | 99.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 1 | 64 | 3,371 | 13.17 | 18.64 | 34.49 | 100.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 2 | 1 | 2,632 | 10.28 | 0.38 | 0.46 | 111.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 2 | 8 | 8,063 | 31.50 | 0.93 | 2.36 | 194.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 2 | 16 | 8,371 | 32.70 | 1.78 | 4.73 | 197.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 2 | 32 | 8,798 | 34.37 | 3.46 | 7.97 | 199.1% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 2 | 64 | 8,322 | 32.51 | 7.38 | 17.52 | 199.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 4 | 1 | 1,856 | 7.25 | 0.53 | 0.63 | 114.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 4 | 8 | 4,967 | 19.40 | 1.43 | 4.24 | 206.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 4 | 16 | 5,164 | 20.17 | 2.69 | 9.02 | 211.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 4 | 32 | 5,126 | 20.03 | 5.39 | 19.15 | 208.5% | measured (2/2 runs) |
| SeaweedFS | Range GET | 64KiB | 4 | 64 | 5,004 | 19.55 | 10.82 | 40.41 | 208.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 1 | 1 | 2,132 | 8.33 | 0.46 | 0.73 | 78.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 1 | 8 | 3,023 | 11.81 | 2.57 | 4.91 | 100.1% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 1 | 16 | 3,229 | 12.61 | 4.87 | 8.87 | 100.3% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 1 | 32 | 3,294 | 12.87 | 9.33 | 25.54 | 99.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 1 | 64 | 3,414 | 13.34 | 18.42 | 34.62 | 99.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 2 | 1 | 2,606 | 10.18 | 0.38 | 0.47 | 110.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 2 | 8 | 7,942 | 31.02 | 0.94 | 2.31 | 195.1% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 2 | 16 | 8,541 | 33.36 | 1.77 | 4.28 | 198.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 2 | 32 | 8,906 | 34.79 | 3.41 | 8.01 | 198.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 2 | 64 | 8,909 | 34.80 | 6.79 | 16.20 | 199.1% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 4 | 1 | 1,821 | 7.11 | 0.54 | 0.67 | 114.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 4 | 8 | 4,955 | 19.36 | 1.43 | 4.27 | 207.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 4 | 16 | 5,194 | 20.29 | 2.67 | 8.93 | 212.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 4 | 32 | 5,200 | 20.31 | 5.29 | 18.77 | 212.0% | measured (2/2 runs) |
| SeaweedFS | Range GET | 1MiB | 4 | 64 | 5,063 | 19.78 | 10.71 | 39.03 | 209.5% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 1 | 1 | 2,171 | 8.48 | 0.44 | 0.57 | 77.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 1 | 8 | 3,058 | 11.94 | 2.55 | 4.49 | 99.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 1 | 16 | 3,265 | 12.75 | 4.81 | 8.85 | 100.2% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 1 | 32 | 3,438 | 13.43 | 9.10 | 17.25 | 99.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 1 | 64 | 3,454 | 13.49 | 18.16 | 34.93 | 99.7% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 2 | 1 | 2,645 | 10.33 | 0.37 | 0.62 | 109.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 2 | 8 | 8,043 | 31.42 | 0.93 | 2.25 | 195.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 2 | 16 | 8,509 | 33.24 | 1.78 | 4.18 | 198.8% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 2 | 32 | 8,673 | 33.88 | 3.50 | 8.06 | 199.1% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 2 | 64 | 8,676 | 33.89 | 7.02 | 16.17 | 199.1% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 4 | 1 | 1,861 | 7.27 | 0.53 | 0.63 | 113.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 4 | 8 | 5,008 | 19.56 | 1.41 | 4.23 | 208.9% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 4 | 16 | 5,144 | 20.09 | 2.71 | 8.82 | 211.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 4 | 32 | 5,114 | 19.98 | 5.39 | 19.05 | 210.6% | measured (2/2 runs) |
| SeaweedFS | Range GET | 16MiB | 4 | 64 | 5,034 | 19.66 | 10.79 | 39.63 | 209.9% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 1 | 8 | 1,811 | 7.07 | 3.50 | 34.79 | 19.1% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 1 | 32 | 1,822 | 7.12 | 13.86 | 86.17 | 19.9% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 2 | 8 | 3,057 | 11.94 | 2.41 | 10.21 | 35.7% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 2 | 32 | 2,839 | 11.09 | 10.41 | 23.18 | 33.7% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 4 | 8 | 2,995 | 11.70 | 1.55 | 28.94 | 27.1% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 4 | 32 | 3,667 | 14.32 | 5.92 | 54.92 | 28.8% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 1 | 8 | 1,999 | 31.23 | 3.74 | 8.27 | 26.1% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 1 | 32 | 1,851 | 28.93 | 15.52 | 44.82 | 24.3% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 2 | 8 | 2,619 | 40.92 | 2.79 | 12.83 | 36.5% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 2 | 32 | 2,567 | 40.11 | 11.47 | 23.81 | 36.4% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 4 | 8 | 3,298 | 51.53 | 1.57 | 26.41 | 35.5% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 4 | 32 | 2,889 | 45.14 | 6.48 | 152.48 | 27.9% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 1 | 8 | 1,526 | 95.40 | 4.68 | 14.36 | 27.6% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 1 | 32 | 1,612 | 101 | 18.98 | 35.68 | 29.8% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 2 | 8 | 2,226 | 139 | 3.30 | 11.71 | 45.4% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 2 | 32 | 2,281 | 143 | 13.12 | 23.59 | 45.9% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 4 | 8 | 2,417 | 151 | 2.56 | 18.99 | 38.9% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 4 | 32 | 2,650 | 166 | 10.23 | 37.62 | 40.2% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 1 | 8 | 143 | 143 | 48.33 | 194.14 | 16.8% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 1 | 32 | 152 | 152 | 191.45 | 398.71 | 19.2% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 2 | 8 | 429 | 429 | 17.27 | 45.22 | 59.9% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 2 | 32 | 429 | 429 | 71.09 | 131.26 | 61.7% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 4 | 8 | 223 | 223 | 32.80 | 106.71 | 27.2% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 4 | 32 | 211 | 211 | 144.03 | 295.92 | 26.7% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 1 | 8 | 11.14 | 178 | 728.53 | 1063.80 | 26.1% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 1 | 32 | 9.74 | 156 | 3151.73 | 4027.65 | 23.7% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 2 | 8 | 25.62 | 410 | 302.37 | 502.34 | 66.8% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 2 | 32 | 24.03 | 385 | 1289.08 | 1993.38 | 68.6% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 4 | 8 | 13.73 | 220 | 598.98 | 816.46 | 32.5% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 4 | 32 | 13.54 | 217 | 2121.88 | 4017.64 | 36.2% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 1 | 8 | 2.44 | 156 | 3476.93 | 4204.69 | 26.5% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 1 | 32 | 2.48 | 159 | 13036.04 | 13102.75 | 33.8% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 2 | 8 | 5.85 | 374 | 1367.71 | 1640.85 | 71.3% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 2 | 32 | 5.13 | 329 | 6213.35 | 6232.96 | 72.8% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 4 | 8 | 3.19 | 204 | 2538.06 | 2764.76 | 36.5% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 4 | 32 | 3.04 | 194 | 10552.35 | 10623.96 | 43.2% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 1 | 8 | 0.66 | 170 | 12097.53 | 12188.93 | 36.0% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 2 | 8 | 1.50 | 384 | 5308.41 | 6082.99 | 94.3% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 4 | 8 | 0.92 | 235 | 8706.22 | 8753.70 | 49.5% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 4KiB | 1 | 8 | 10,240 | 40.00 | 0.76 | 1.51 | 37.7% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 1 | 32 | 12,232 | 47.78 | 2.53 | 5.70 | 38.1% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 2 | 8 | 11,843 | 46.26 | 0.57 | 2.31 | 60.9% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 2 | 32 | 13,727 | 53.62 | 1.98 | 9.28 | 63.0% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 4 | 8 | 14,384 | 56.19 | 0.49 | 1.68 | 60.5% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 4 | 32 | 18,452 | 72.08 | 1.50 | 6.09 | 58.7% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 1 | 8 | 10,164 | 159 | 0.77 | 1.48 | 38.4% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 1 | 32 | 11,934 | 186 | 2.60 | 5.85 | 38.1% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 2 | 8 | 11,511 | 180 | 0.60 | 2.31 | 62.3% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 2 | 32 | 13,305 | 208 | 2.05 | 9.47 | 63.9% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 4 | 8 | 14,017 | 219 | 0.50 | 1.72 | 62.1% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 4 | 32 | 17,744 | 277 | 1.57 | 6.08 | 60.2% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 1 | 8 | 9,010 | 563 | 0.88 | 1.56 | 38.6% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 1 | 32 | 9,905 | 619 | 3.13 | 7.02 | 38.8% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 2 | 8 | 10,109 | 632 | 0.68 | 2.59 | 64.4% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 2 | 32 | 11,136 | 696 | 2.50 | 10.68 | 65.2% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 4 | 8 | 12,375 | 773 | 0.58 | 1.85 | 63.1% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 4 | 32 | 14,759 | 922 | 1.89 | 6.92 | 61.7% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 1 | 8 | 1,781 | 1,781 | 4.43 | 5.31 | 39.9% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 1 | 32 | 1,572 | 1,572 | 20.37 | 22.06 | 42.5% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 2 | 8 | 2,511 | 2,511 | 3.20 | 7.70 | 70.4% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 2 | 32 | 2,599 | 2,599 | 11.90 | 34.60 | 74.2% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 4 | 8 | 3,711 | 3,711 | 2.01 | 4.96 | 76.3% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 4 | 32 | 3,770 | 3,770 | 7.70 | 21.94 | 79.5% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 1 | 8 | 103 | 1,646 | 77.15 | 111.50 | 48.1% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 1 | 32 | 96.91 | 1,551 | 314.04 | 490.14 | 46.6% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 2 | 8 | 195 | 3,123 | 39.99 | 62.36 | 100.8% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 2 | 32 | 175 | 2,808 | 175.08 | 264.27 | 102.5% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 4 | 8 | 204 | 3,260 | 27.88 | 46.41 | 107.9% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 4 | 32 | 255 | 4,080 | 121.51 | 214.39 | 93.4% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 1 | 8 | 24.59 | 1,574 | 312.65 | 490.90 | 51.4% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 1 | 32 | 21.89 | 1,401 | 1275.04 | 2006.68 | 49.1% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 2 | 8 | 45.89 | 2,937 | 158.37 | 283.38 | 112.9% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 2 | 32 | 37.85 | 2,422 | 792.54 | 1321.21 | 114.3% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 4 | 8 | 71.63 | 4,584 | 113.28 | 172.16 | 109.0% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 4 | 32 | 64.01 | 4,097 | 478.37 | 853.98 | 88.7% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 1 | 8 | 5.50 | 1,407 | 1345.69 | 1970.85 | 54.4% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 2 | 8 | 11.56 | 2,961 | 704.87 | 939.70 | 128.4% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 4 | 8 | 17.92 | 4,589 | 438.55 | 620.78 | 114.3% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | Mixed | 4KiB | 1 | 1 | 1,531 | 5.98 | 0.23 | 8.11 | 11.0% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 1 | 8 | 4,945 | 19.32 | 0.98 | 9.16 | 22.9% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 1 | 16 | 6,617 | 25.85 | 1.97 | 12.02 | 27.6% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 1 | 32 | 4,604 | 17.98 | 4.17 | 77.11 | 18.5% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 1 | 64 | 1,401 | 5.47 | 11.18 | 467.27 | 7.1% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 2 | 1 | 4,031 | 15.75 | 0.13 | 0.86 | 16.4% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 2 | 8 | 13,977 | 54.60 | 0.35 | 2.19 | 45.0% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 2 | 16 | 14,558 | 56.87 | 0.91 | 3.43 | 42.4% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 2 | 32 | 15,457 | 60.38 | 1.83 | 6.40 | 41.9% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 2 | 64 | 15,531 | 60.67 | 3.61 | 13.07 | 42.3% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 4 | 1 | 3,741 | 14.62 | 0.19 | 0.66 | 20.3% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 4 | 8 | 12,830 | 50.12 | 0.45 | 2.59 | 60.6% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 4 | 16 | 15,479 | 60.46 | 0.79 | 3.98 | 60.6% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 4 | 32 | 16,937 | 66.16 | 1.55 | 6.55 | 58.6% | measured (2/2 runs) |
| HS5 | Mixed | 4KiB | 4 | 64 | 18,193 | 71.07 | 3.03 | 11.86 | 57.2% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 1 | 1 | 1,813 | 28.32 | 0.24 | 5.32 | 13.2% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 1 | 8 | 4,281 | 66.89 | 1.06 | 15.81 | 22.0% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 1 | 16 | 5,201 | 81.27 | 2.23 | 20.54 | 24.2% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 1 | 32 | 3,879 | 60.60 | 4.71 | 66.81 | 18.2% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 1 | 64 | 2,274 | 35.53 | 10.99 | 271.22 | 11.7% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 2 | 1 | 3,850 | 60.16 | 0.13 | 0.87 | 17.4% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 2 | 8 | 12,990 | 203 | 0.38 | 2.23 | 47.3% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 2 | 16 | 14,089 | 220 | 0.97 | 3.35 | 43.9% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 2 | 32 | 14,772 | 231 | 1.97 | 6.06 | 43.3% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 2 | 64 | 12,697 | 198 | 3.97 | 12.58 | 37.8% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 4 | 1 | 3,495 | 54.61 | 0.21 | 0.70 | 21.7% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 4 | 8 | 10,470 | 164 | 0.55 | 3.15 | 56.2% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 4 | 16 | 13,711 | 214 | 0.90 | 4.21 | 62.8% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 4 | 32 | 15,207 | 238 | 1.73 | 6.97 | 61.2% | measured (2/2 runs) |
| HS5 | Mixed | 16KiB | 4 | 64 | 15,987 | 250 | 3.43 | 13.10 | 59.4% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 1 | 1 | 2,033 | 127 | 0.27 | 2.17 | 18.7% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 1 | 8 | 2,700 | 169 | 1.32 | 77.57 | 19.3% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 1 | 16 | 4,186 | 262 | 2.86 | 16.61 | 26.5% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 1 | 32 | 2,047 | 128 | 6.62 | 193.38 | 14.4% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 1 | 64 | 3,976 | 248 | 11.72 | 122.80 | 24.9% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 2 | 1 | 3,378 | 211 | 0.15 | 1.02 | 19.6% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 2 | 8 | 10,655 | 666 | 0.46 | 2.87 | 49.7% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 2 | 16 | 11,154 | 697 | 1.20 | 4.32 | 47.6% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 2 | 32 | 9,556 | 597 | 2.54 | 8.12 | 40.2% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 2 | 64 | 11,633 | 727 | 5.10 | 13.74 | 48.5% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 4 | 1 | 2,911 | 182 | 0.23 | 0.97 | 23.8% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 4 | 8 | 9,170 | 573 | 0.61 | 3.43 | 66.6% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 4 | 16 | 10,528 | 658 | 1.17 | 5.23 | 67.9% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 4 | 32 | 11,452 | 716 | 2.34 | 8.82 | 66.8% | measured (2/2 runs) |
| HS5 | Mixed | 64KiB | 4 | 64 | 12,034 | 752 | 4.64 | 15.63 | 66.7% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 1 | 1 | 361 | 361 | 0.72 | 100.43 | 23.9% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 1 | 8 | 743 | 743 | 7.55 | 72.19 | 27.8% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 1 | 16 | 509 | 509 | 16.97 | 317.79 | 22.9% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 1 | 32 | 643 | 643 | 33.45 | 167.19 | 31.1% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 1 | 64 | 559 | 559 | 77.49 | 400.37 | 26.7% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 2 | 1 | 836 | 836 | 0.43 | 8.13 | 30.6% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 2 | 8 | 964 | 964 | 2.86 | 38.22 | 33.0% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 2 | 16 | 961 | 961 | 11.27 | 59.78 | 34.3% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 2 | 32 | 954 | 954 | 27.56 | 104.27 | 35.2% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 2 | 64 | 963 | 963 | 52.96 | 184.91 | 36.3% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 4 | 1 | 932 | 932 | 0.66 | 3.30 | 45.6% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 4 | 8 | 1,581 | 1,581 | 2.11 | 37.68 | 76.0% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 4 | 16 | 1,726 | 1,726 | 5.34 | 52.55 | 72.8% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 4 | 32 | 1,534 | 1,534 | 13.71 | 89.07 | 68.4% | measured (2/2 runs) |
| HS5 | Mixed | 1MiB | 4 | 64 | 1,521 | 1,521 | 31.09 | 151.57 | 69.8% | measured (2/2 runs) |
| HS5 | Mixed | 16MiB | 1 | 1 | 32.52 | 520 | 9.37 | 211.80 | 25.8% | measured (2/2 runs) |
| HS5 | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 2 | 1 | 47.99 | 768 | 4.51 | 122.10 | 27.0% | measured (2/2 runs) |
| HS5 | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 4 | 1 | 85.66 | 1,371 | 5.51 | 55.05 | 63.2% | measured (2/2 runs) |
| HS5 | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| HS5 | Range GET | 4KiB | 1 | 1 | 5,152 | 20.12 | 0.18 | 0.25 | 52.5% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 1 | 8 | 6,198 | 24.21 | 1.10 | 3.71 | 75.2% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 1 | 16 | 6,193 | 24.19 | 2.19 | 7.71 | 75.6% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 1 | 32 | 6,136 | 23.97 | 4.43 | 14.97 | 74.6% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 1 | 64 | 6,020 | 23.52 | 9.65 | 30.15 | 74.6% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 2 | 1 | 9,016 | 35.22 | 0.11 | 0.13 | 52.2% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 2 | 8 | 11,208 | 43.78 | 0.63 | 2.02 | 66.2% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 2 | 16 | 10,991 | 42.93 | 1.24 | 4.37 | 64.2% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 2 | 32 | 10,733 | 41.93 | 2.51 | 9.32 | 64.1% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 2 | 64 | 10,508 | 41.05 | 4.88 | 19.75 | 62.3% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 4 | 1 | 6,663 | 26.03 | 0.14 | 0.20 | 47.0% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 4 | 8 | 7,222 | 28.21 | 0.94 | 3.37 | 67.7% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 4 | 16 | 7,040 | 27.50 | 1.86 | 7.33 | 67.3% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 4 | 32 | 7,050 | 27.54 | 3.60 | 15.15 | 67.4% | measured (2/2 runs) |
| HS5 | Range GET | 4KiB | 4 | 64 | 6,859 | 26.79 | 7.38 | 30.52 | 64.6% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 1 | 1 | 4,564 | 17.83 | 0.22 | 0.29 | 52.0% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 1 | 8 | 6,217 | 24.28 | 1.09 | 3.77 | 75.9% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 1 | 16 | 6,227 | 24.32 | 2.15 | 7.80 | 75.6% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 1 | 32 | 6,143 | 24.00 | 4.40 | 15.08 | 75.0% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 1 | 64 | 6,011 | 23.48 | 9.30 | 30.50 | 74.0% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 2 | 1 | 8,603 | 33.60 | 0.11 | 0.21 | 51.5% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 2 | 8 | 11,137 | 43.50 | 0.63 | 2.04 | 65.4% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 2 | 16 | 11,191 | 43.71 | 1.24 | 4.31 | 64.2% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 2 | 32 | 11,024 | 43.06 | 2.41 | 9.16 | 63.1% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 2 | 64 | 10,481 | 40.94 | 4.91 | 19.73 | 62.1% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 4 | 1 | 6,715 | 26.23 | 0.14 | 0.20 | 46.5% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 4 | 8 | 7,163 | 27.98 | 0.95 | 3.40 | 68.2% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 4 | 16 | 7,079 | 27.65 | 1.85 | 7.30 | 68.1% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 4 | 32 | 6,985 | 27.29 | 3.63 | 15.47 | 66.8% | measured (2/2 runs) |
| HS5 | Range GET | 16KiB | 4 | 64 | 6,887 | 26.90 | 7.24 | 31.35 | 66.3% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 1 | 1 | 4,580 | 17.89 | 0.20 | 0.29 | 51.7% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 1 | 8 | 6,238 | 24.37 | 1.09 | 3.78 | 75.4% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 1 | 16 | 6,220 | 24.30 | 2.15 | 7.86 | 75.6% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 1 | 32 | 6,166 | 24.08 | 4.35 | 15.34 | 74.8% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 1 | 64 | 6,042 | 23.60 | 9.47 | 29.32 | 74.1% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 2 | 1 | 8,869 | 34.64 | 0.11 | 0.13 | 51.7% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 2 | 8 | 11,094 | 43.33 | 0.63 | 2.06 | 65.2% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 2 | 16 | 10,712 | 41.84 | 1.27 | 4.68 | 65.2% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 2 | 32 | 10,850 | 42.38 | 2.43 | 9.28 | 64.1% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 2 | 64 | 10,799 | 42.18 | 4.69 | 18.90 | 62.4% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 4 | 1 | 6,575 | 25.68 | 0.15 | 0.28 | 46.5% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 4 | 8 | 7,174 | 28.02 | 0.95 | 3.37 | 68.4% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 4 | 16 | 7,039 | 27.50 | 1.87 | 7.27 | 67.6% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 4 | 32 | 7,012 | 27.39 | 3.61 | 15.22 | 67.5% | measured (2/2 runs) |
| HS5 | Range GET | 64KiB | 4 | 64 | 6,907 | 26.98 | 7.22 | 31.49 | 66.3% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 1 | 1 | 4,600 | 17.97 | 0.21 | 0.28 | 52.0% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 1 | 8 | 6,217 | 24.29 | 1.10 | 3.78 | 75.4% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 1 | 16 | 6,211 | 24.26 | 2.16 | 7.77 | 76.1% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 1 | 32 | 6,166 | 24.08 | 4.37 | 15.22 | 75.4% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 1 | 64 | 6,022 | 23.53 | 9.73 | 31.34 | 73.9% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 2 | 1 | 8,839 | 34.53 | 0.11 | 0.13 | 52.0% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 2 | 8 | 11,007 | 43.00 | 0.64 | 2.04 | 65.2% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 2 | 16 | 10,751 | 42.00 | 1.28 | 4.50 | 63.7% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 2 | 32 | 10,659 | 41.64 | 2.47 | 9.50 | 63.9% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 2 | 64 | 10,503 | 41.03 | 4.81 | 19.76 | 62.8% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 4 | 1 | 6,656 | 26.00 | 0.15 | 0.20 | 46.7% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 4 | 8 | 7,173 | 28.02 | 0.95 | 3.37 | 67.9% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 4 | 16 | 7,057 | 27.57 | 1.86 | 7.33 | 67.6% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 4 | 32 | 6,992 | 27.31 | 3.65 | 15.02 | 67.6% | measured (2/2 runs) |
| HS5 | Range GET | 1MiB | 4 | 64 | 6,900 | 26.95 | 7.23 | 31.01 | 66.2% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 1 | 1 | 4,610 | 18.01 | 0.22 | 0.28 | 51.5% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 1 | 8 | 6,244 | 24.39 | 1.10 | 3.74 | 74.9% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 1 | 16 | 6,209 | 24.25 | 2.18 | 7.74 | 75.1% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 1 | 32 | 6,107 | 23.86 | 4.50 | 15.07 | 74.4% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 1 | 64 | 6,032 | 23.56 | 9.30 | 30.49 | 74.1% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 2 | 1 | 8,795 | 34.35 | 0.11 | 0.14 | 51.7% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 2 | 8 | 10,846 | 42.37 | 0.65 | 2.11 | 64.5% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 2 | 16 | 10,782 | 42.12 | 1.28 | 4.45 | 63.6% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 2 | 32 | 10,477 | 40.93 | 2.55 | 9.58 | 63.2% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 2 | 64 | 10,436 | 40.77 | 4.87 | 19.82 | 61.6% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 4 | 1 | 6,616 | 25.84 | 0.14 | 0.24 | 46.8% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 4 | 8 | 7,265 | 28.38 | 0.93 | 3.32 | 67.5% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 4 | 16 | 7,104 | 27.75 | 1.85 | 7.26 | 66.9% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 4 | 32 | 7,018 | 27.41 | 3.62 | 14.97 | 66.7% | measured (2/2 runs) |
| HS5 | Range GET | 16MiB | 4 | 64 | 6,882 | 26.88 | 7.27 | 30.72 | 66.2% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 1 | 8 | 2,425 | 9.47 | 3.46 | 5.71 | 38.2% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 1 | 32 | 2,500 | 9.76 | 12.40 | 16.00 | 38.0% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 2 | 8 | 3,671 | 14.34 | 2.08 | 4.91 | 66.9% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 2 | 32 | 3,883 | 15.17 | 7.57 | 15.06 | 71.4% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 4 | 8 | 4,186 | 16.35 | 1.62 | 5.12 | 69.8% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 4 | 32 | 4,184 | 16.34 | 5.88 | 29.21 | 68.5% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 1 | 8 | 2,061 | 32.21 | 3.91 | 6.28 | 37.3% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 1 | 32 | 2,232 | 34.88 | 14.29 | 17.79 | 39.2% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 2 | 8 | 3,055 | 47.73 | 2.39 | 5.37 | 63.9% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 2 | 32 | 3,214 | 50.21 | 8.52 | 88.25 | 67.5% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 4 | 8 | 3,079 | 48.11 | 2.04 | 6.68 | 59.0% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 4 | 32 | 4,050 | 63.29 | 6.50 | 21.29 | 75.2% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 1 | 8 | 1,660 | 104 | 5.30 | 7.91 | 38.8% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 1 | 32 | 1,560 | 97.49 | 19.18 | 156.07 | 36.8% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 2 | 8 | 2,548 | 159 | 3.13 | 6.69 | 71.5% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 2 | 32 | 2,678 | 167 | 11.68 | 18.93 | 74.9% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 4 | 8 | 2,865 | 179 | 2.31 | 6.68 | 73.1% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 4 | 32 | 3,182 | 199 | 8.42 | 26.21 | 78.9% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 1 | 8 | 289 | 289 | 30.80 | 36.54 | 39.5% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 1 | 32 | 288 | 288 | 106.55 | 389.39 | 40.3% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 2 | 8 | 442 | 442 | 19.60 | 31.45 | 77.1% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 2 | 32 | 422 | 422 | 73.61 | 175.74 | 74.5% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 4 | 8 | 675 | 675 | 10.95 | 28.01 | 102.7% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 4 | 32 | 680 | 680 | 45.32 | 92.55 | 106.2% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 1 | 8 | 20.45 | 327 | 380.33 | 559.90 | 51.6% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 1 | 32 | 20.56 | 329 | 1504.96 | 2064.94 | 56.1% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 2 | 8 | 30.00 | 480 | 270.52 | 394.24 | 98.0% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 2 | 32 | 30.35 | 486 | 985.44 | 1613.11 | 103.1% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 4 | 8 | 49.20 | 787 | 160.80 | 234.17 | 140.2% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 4 | 32 | 30.95 | 495 | 705.21 | 1955.95 | 106.5% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 1 | 8 | 4.55 | 291 | 1714.55 | 2675.98 | 61.3% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 1 | 32 | 2.86 | 183 | 10464.59 | 11242.48 | 48.7% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 2 | 8 | 6.19 | 396 | 1258.28 | 1639.66 | 114.4% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 2 | 32 | 4.05 | 259 | 7291.10 | 7902.86 | 85.8% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 4 | 8 | 7.80 | 499 | 748.85 | 2229.85 | 125.8% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 4 | 32 | 2.54 | 163 | 11614.76 | 12573.89 | 52.6% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 1 | 8 | 0.72 | 184 | 10873.63 | 11197.33 | 48.5% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 2 | 8 | 0.92 | 235 | 8397.11 | 8710.33 | 78.6% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 4 | 8 | 0.82 | 210 | 9342.65 | 9760.84 | 62.9% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 4KiB | 1 | 8 | 4,337 | 16.94 | 1.92 | 3.78 | 39.7% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 1 | 32 | 4,360 | 17.03 | 7.11 | 10.85 | 39.9% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 2 | 8 | 5,256 | 20.53 | 1.34 | 3.65 | 59.9% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 2 | 32 | 5,485 | 21.43 | 5.19 | 13.67 | 63.0% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 4 | 8 | 6,337 | 24.75 | 1.11 | 3.67 | 65.0% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 4 | 32 | 6,929 | 27.07 | 4.13 | 12.12 | 69.2% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 1 | 8 | 4,081 | 63.77 | 2.05 | 3.97 | 39.8% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 1 | 32 | 4,084 | 63.81 | 7.60 | 11.39 | 40.3% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 2 | 8 | 5,126 | 80.10 | 1.37 | 3.79 | 62.2% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 2 | 32 | 5,224 | 81.62 | 5.51 | 13.70 | 64.0% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 4 | 8 | 6,072 | 94.87 | 1.15 | 3.86 | 65.7% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 4 | 32 | 6,580 | 103 | 4.36 | 12.86 | 69.8% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 1 | 8 | 3,992 | 249 | 2.09 | 4.10 | 40.3% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 1 | 32 | 4,060 | 254 | 7.68 | 11.63 | 40.6% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 2 | 8 | 4,764 | 298 | 1.48 | 4.13 | 61.2% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 2 | 32 | 4,947 | 309 | 5.76 | 14.98 | 63.7% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 4 | 8 | 5,841 | 365 | 1.21 | 4.00 | 66.9% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 4 | 32 | 6,360 | 398 | 4.57 | 12.96 | 71.0% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 1 | 8 | 2,863 | 2,863 | 2.53 | 6.54 | 43.2% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 1 | 32 | 3,165 | 3,165 | 8.80 | 45.64 | 46.1% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 2 | 8 | 1,807 | 1,807 | 4.15 | 9.84 | 48.0% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 2 | 32 | 1,839 | 1,839 | 17.52 | 34.57 | 47.3% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 4 | 8 | 3,005 | 3,005 | 2.46 | 6.19 | 56.7% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 4 | 32 | 3,114 | 3,114 | 9.59 | 23.58 | 59.3% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 1 | 8 | 364 | 5,822 | 20.78 | 47.59 | 35.4% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 1 | 32 | 374 | 5,985 | 78.54 | 194.50 | 45.2% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 2 | 8 | 180 | 2,880 | 43.13 | 81.86 | 25.3% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 2 | 32 | 180 | 2,880 | 167.89 | 329.48 | 45.3% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 4 | 8 | 377 | 6,031 | 20.47 | 39.09 | 31.2% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 4 | 32 | 393 | 6,287 | 78.08 | 159.11 | 52.8% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 1 | 8 | 94.24 | 6,031 | 81.26 | 163.13 | 41.0% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 1 | 32 | 93.22 | 5,966 | 312.92 | 704.68 | 49.3% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 2 | 8 | 45.80 | 2,931 | 165.21 | 343.26 | 37.3% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 2 | 32 | 45.63 | 2,920 | 654.74 | 1202.88 | 70.2% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 4 | 8 | 108 | 6,909 | 72.96 | 106.42 | 41.2% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 4 | 32 | 107 | 6,823 | 293.96 | 448.65 | 54.3% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 1 | 8 | 23.24 | 5,950 | 332.77 | 752.69 | 43.2% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 1 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 2 | 8 | 11.79 | 3,019 | 643.29 | 1026.05 | 58.5% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 2 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 4 | 8 | 28.26 | 7,234 | 280.06 | 361.80 | 44.8% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 4 | 32 | - | - | - | - | - | not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | Mixed | 4KiB | 1 | 1 | 2,106 | 8.23 | 0.42 | 1.00 | 26.7% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 1 | 8 | 4,083 | 15.95 | 2.04 | 3.82 | 39.9% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 1 | 16 | 4,041 | 15.79 | 3.92 | 6.74 | 40.0% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 1 | 32 | 4,081 | 15.94 | 7.65 | 10.96 | 40.3% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 1 | 64 | 3,980 | 15.55 | 15.60 | 27.57 | 39.6% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 2 | 1 | 2,872 | 11.22 | 0.30 | 0.86 | 28.2% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 2 | 8 | 8,177 | 31.94 | 0.84 | 2.76 | 58.7% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 2 | 16 | 9,130 | 35.66 | 1.54 | 4.25 | 62.9% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 2 | 32 | 9,005 | 35.17 | 3.05 | 8.14 | 62.8% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 2 | 64 | 9,166 | 35.80 | 6.13 | 15.15 | 64.4% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 4 | 1 | 2,402 | 9.38 | 0.37 | 1.06 | 28.5% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 4 | 8 | 7,495 | 29.28 | 0.92 | 3.46 | 62.3% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 4 | 16 | 8,383 | 32.75 | 1.67 | 5.43 | 64.9% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 4 | 32 | 9,075 | 35.45 | 3.10 | 9.65 | 66.4% | measured (2/2 runs) |
| VersityGW | Mixed | 4KiB | 4 | 64 | 9,022 | 35.24 | 6.30 | 18.91 | 66.2% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 1 | 1 | 2,034 | 31.77 | 0.43 | 1.01 | 28.1% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 1 | 8 | 3,684 | 57.57 | 2.22 | 4.22 | 39.8% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 1 | 16 | 3,724 | 58.19 | 4.26 | 7.29 | 40.2% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 1 | 32 | 3,715 | 58.05 | 8.33 | 12.07 | 39.8% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 1 | 64 | 3,683 | 57.55 | 16.77 | 27.18 | 40.2% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 2 | 1 | 2,731 | 42.67 | 0.31 | 0.88 | 29.2% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 2 | 8 | 7,842 | 123 | 0.91 | 2.79 | 61.9% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 2 | 16 | 8,535 | 133 | 1.67 | 4.49 | 65.2% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 2 | 32 | 8,633 | 135 | 3.18 | 8.33 | 64.9% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 2 | 64 | 8,847 | 138 | 6.47 | 15.42 | 68.2% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 4 | 1 | 2,313 | 36.14 | 0.38 | 1.09 | 29.7% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 4 | 8 | 6,986 | 109 | 0.98 | 3.69 | 63.1% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 4 | 16 | 7,911 | 124 | 1.77 | 5.87 | 66.9% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 4 | 32 | 8,415 | 131 | 3.39 | 9.95 | 68.4% | measured (2/2 runs) |
| VersityGW | Mixed | 16KiB | 4 | 64 | 8,772 | 137 | 6.58 | 18.02 | 70.2% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 1 | 1 | 1,843 | 115 | 0.45 | 1.14 | 28.3% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 1 | 8 | 3,256 | 204 | 2.49 | 4.88 | 40.5% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 1 | 16 | 3,246 | 203 | 4.87 | 8.19 | 40.6% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 1 | 32 | 3,227 | 202 | 9.58 | 15.78 | 40.7% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 1 | 64 | 3,274 | 205 | 19.29 | 23.92 | 41.0% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 2 | 1 | 2,383 | 149 | 0.33 | 1.09 | 30.7% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 2 | 8 | 6,732 | 421 | 1.09 | 3.11 | 63.7% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 2 | 16 | 7,188 | 449 | 2.05 | 5.08 | 67.7% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 2 | 32 | 6,900 | 431 | 4.07 | 10.16 | 66.6% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 2 | 64 | 7,434 | 465 | 7.92 | 17.35 | 70.9% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 4 | 1 | 2,070 | 129 | 0.40 | 1.27 | 30.4% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 4 | 8 | 6,184 | 386 | 1.13 | 3.80 | 66.5% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 4 | 16 | 6,917 | 432 | 2.07 | 6.22 | 69.7% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 4 | 32 | 7,362 | 460 | 3.91 | 11.15 | 71.6% | measured (2/2 runs) |
| VersityGW | Mixed | 64KiB | 4 | 64 | 7,571 | 473 | 7.69 | 21.19 | 73.1% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 1 | 1 | 637 | 637 | 1.02 | 4.16 | 36.7% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 1 | 8 | 1,072 | 1,072 | 6.88 | 17.84 | 47.8% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 1 | 16 | 1,074 | 1,074 | 14.37 | 29.32 | 47.8% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 1 | 32 | 1,062 | 1,062 | 29.17 | 46.98 | 48.1% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 1 | 64 | 1,031 | 1,031 | 58.03 | 388.85 | 47.4% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 2 | 1 | 714 | 714 | 0.90 | 3.75 | 37.7% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 2 | 8 | 1,863 | 1,863 | 3.97 | 10.34 | 70.2% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 2 | 16 | 2,059 | 2,059 | 7.37 | 16.68 | 76.0% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 2 | 32 | 2,166 | 2,166 | 13.81 | 27.81 | 76.0% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 2 | 64 | 2,373 | 2,373 | 26.50 | 44.12 | 84.8% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 4 | 1 | 743 | 743 | 0.76 | 4.18 | 40.8% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 4 | 8 | 1,952 | 1,952 | 3.32 | 12.19 | 83.8% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 4 | 16 | 2,058 | 2,058 | 6.94 | 20.51 | 86.1% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 4 | 32 | 2,093 | 2,093 | 14.11 | 36.18 | 87.7% | measured (2/2 runs) |
| VersityGW | Mixed | 1MiB | 4 | 64 | 2,101 | 2,101 | 29.07 | 66.83 | 89.1% | measured (2/2 runs) |
| VersityGW | Mixed | 16MiB | 1 | 1 | 62.18 | 995 | 9.56 | 51.33 | 34.9% | measured (2/2 runs) |
| VersityGW | Mixed | 16MiB | 1 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 1 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 1 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 1 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 2 | 1 | 70.85 | 1,134 | 7.76 | 45.74 | 36.9% | measured (2/2 runs) |
| VersityGW | Mixed | 16MiB | 2 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 2 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 2 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 2 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 4 | 1 | 72.07 | 1,153 | 5.88 | 48.78 | 41.3% | measured (2/2 runs) |
| VersityGW | Mixed | 16MiB | 4 | 8 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 4 | 16 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 4 | 32 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Mixed | 16MiB | 4 | 64 | - | - | - | - | - | not measured: Error preparing server: initial number of objects should be at least matching concurrency |
| VersityGW | Range GET | 4KiB | 1 | 1 | 2,827 | 11.04 | 0.33 | 0.59 | 60.2% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 1 | 8 | 3,626 | 14.16 | 2.13 | 4.09 | 83.9% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 1 | 16 | 3,631 | 14.18 | 4.24 | 9.11 | 84.3% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 1 | 32 | 3,606 | 14.09 | 8.45 | 18.38 | 85.2% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 1 | 64 | 3,555 | 13.89 | 17.01 | 37.93 | 84.4% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 2 | 1 | 3,917 | 15.30 | 0.24 | 0.46 | 72.2% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 2 | 8 | 5,718 | 22.33 | 1.33 | 2.95 | 101.4% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 2 | 16 | 5,469 | 21.36 | 2.79 | 6.00 | 97.6% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 2 | 32 | 5,276 | 20.61 | 5.81 | 12.35 | 94.8% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 2 | 64 | 5,018 | 19.60 | 12.06 | 27.84 | 90.5% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 4 | 1 | 3,889 | 15.19 | 0.24 | 0.58 | 66.0% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 4 | 8 | 4,081 | 15.94 | 1.85 | 4.14 | 90.7% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 4 | 16 | 4,079 | 15.93 | 3.68 | 8.72 | 91.3% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 4 | 32 | 4,030 | 15.74 | 7.42 | 18.27 | 91.2% | measured (2/2 runs) |
| VersityGW | Range GET | 4KiB | 4 | 64 | 3,977 | 15.54 | 14.98 | 36.89 | 92.2% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 1 | 1 | 1,681 | 6.57 | 0.39 | 1.70 | 83.2% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 1 | 8 | 1,935 | 7.56 | 4.60 | 6.10 | 100.3% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 1 | 16 | 2,101 | 8.21 | 7.74 | 10.56 | 99.9% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 1 | 32 | 2,081 | 8.13 | 15.47 | 18.93 | 100.0% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 1 | 64 | 2,047 | 8.00 | 30.95 | 38.15 | 99.6% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 2 | 1 | 2,085 | 8.15 | 0.32 | 1.34 | 136.0% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 2 | 8 | 3,521 | 13.75 | 2.17 | 5.17 | 183.1% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 2 | 16 | 3,639 | 14.21 | 4.19 | 9.97 | 185.9% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 2 | 32 | 3,680 | 14.37 | 8.46 | 19.44 | 185.4% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 2 | 64 | 3,518 | 13.74 | 17.99 | 40.30 | 184.7% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 4 | 1 | 1,665 | 6.50 | 0.57 | 1.16 | 160.5% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 4 | 8 | 2,985 | 11.66 | 2.52 | 5.92 | 206.8% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 4 | 16 | 3,186 | 12.44 | 4.70 | 11.55 | 216.5% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 4 | 32 | 3,238 | 12.65 | 9.24 | 23.29 | 218.0% | measured (2/2 runs) |
| VersityGW | Range GET | 16KiB | 4 | 64 | 3,245 | 12.68 | 18.23 | 49.09 | 219.1% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 1 | 1 | 1,523 | 5.95 | 0.42 | 1.75 | 84.5% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 1 | 8 | 1,734 | 6.78 | 5.28 | 6.40 | 100.1% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 1 | 16 | 1,919 | 7.49 | 8.67 | 11.22 | 100.0% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 1 | 32 | 2,071 | 8.09 | 15.45 | 19.67 | 99.7% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 1 | 64 | 2,064 | 8.06 | 30.84 | 35.66 | 99.8% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 2 | 1 | 1,885 | 7.36 | 0.37 | 1.36 | 138.9% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 2 | 8 | 3,352 | 13.09 | 2.27 | 5.55 | 183.5% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 2 | 16 | 3,360 | 13.12 | 4.57 | 11.30 | 185.7% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 2 | 32 | 3,491 | 13.64 | 8.97 | 20.68 | 184.4% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 2 | 64 | 3,427 | 13.39 | 18.45 | 40.06 | 184.9% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 4 | 1 | 1,646 | 6.43 | 0.59 | 1.20 | 161.2% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 4 | 8 | 2,955 | 11.54 | 2.55 | 6.05 | 208.4% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 4 | 16 | 3,201 | 12.50 | 4.68 | 11.57 | 217.8% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 4 | 32 | 3,233 | 12.63 | 9.28 | 22.95 | 218.9% | measured (2/2 runs) |
| VersityGW | Range GET | 64KiB | 4 | 64 | 3,183 | 12.43 | 18.50 | 50.40 | 220.1% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 1 | 1 | 1,538 | 6.01 | 0.40 | 1.86 | 84.0% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 1 | 8 | 1,886 | 7.37 | 4.75 | 6.41 | 100.1% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 1 | 16 | 2,054 | 8.03 | 7.98 | 10.93 | 99.9% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 1 | 32 | 2,045 | 7.99 | 15.75 | 19.48 | 99.9% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 1 | 64 | 1,980 | 7.73 | 32.11 | 37.87 | 99.9% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 2 | 1 | 1,837 | 7.18 | 0.37 | 1.56 | 139.2% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 2 | 8 | 3,266 | 12.76 | 2.32 | 6.00 | 183.1% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 2 | 16 | 3,475 | 13.57 | 4.42 | 10.47 | 185.9% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 2 | 32 | 3,496 | 13.65 | 8.88 | 20.12 | 185.8% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 2 | 64 | 3,399 | 13.28 | 18.46 | 42.39 | 185.1% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 4 | 1 | 1,694 | 6.62 | 0.51 | 1.24 | 159.0% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 4 | 8 | 2,957 | 11.55 | 2.54 | 5.92 | 210.2% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 4 | 16 | 3,151 | 12.31 | 4.74 | 11.75 | 219.0% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 4 | 32 | 3,179 | 12.42 | 9.37 | 24.59 | 213.9% | measured (2/2 runs) |
| VersityGW | Range GET | 1MiB | 4 | 64 | 3,157 | 12.33 | 18.77 | 49.75 | 214.0% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 1 | 1 | 1,583 | 6.19 | 0.50 | 1.43 | 85.3% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 1 | 8 | 2,014 | 7.87 | 4.16 | 6.29 | 99.9% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 1 | 16 | 2,014 | 7.87 | 8.11 | 10.55 | 100.1% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 1 | 32 | 1,996 | 7.80 | 16.11 | 19.29 | 99.8% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 1 | 64 | 1,974 | 7.71 | 32.30 | 37.40 | 99.8% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 2 | 1 | 2,019 | 7.89 | 0.34 | 1.37 | 135.5% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 2 | 8 | 3,341 | 13.05 | 2.22 | 5.58 | 185.9% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 2 | 16 | 3,440 | 13.44 | 4.40 | 11.03 | 185.7% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 2 | 32 | 3,359 | 13.12 | 9.26 | 21.57 | 186.3% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 2 | 64 | 3,405 | 13.30 | 18.60 | 43.85 | 186.1% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 4 | 1 | 1,720 | 6.72 | 0.53 | 1.17 | 155.6% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 4 | 8 | 2,982 | 11.65 | 2.53 | 5.77 | 207.7% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 4 | 16 | 3,189 | 12.46 | 4.70 | 11.46 | 215.8% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 4 | 32 | 3,195 | 12.48 | 9.42 | 23.52 | 216.6% | measured (2/2 runs) |
| VersityGW | Range GET | 16MiB | 4 | 64 | 3,210 | 12.54 | 18.50 | 49.67 | 217.1% | measured (2/2 runs) |

## Unmeasured Cells

- AwanFS PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- AwanFS Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- MinIO Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- RustFS Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- Garage Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- Garage Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- SeaweedFS Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- HS5 Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW PUT 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=1 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=2 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=4 c=32: not measured: estimated in-flight working set (8192 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW Mixed 16MiB cores=1 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=1 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=1 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=1 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=2 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=2 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=2 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=2 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=4 c=8: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=4 c=16: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=4 c=32: not measured: Error preparing server: initial number of objects should be at least matching concurrency
- VersityGW Mixed 16MiB cores=4 c=64: not measured: Error preparing server: initial number of objects should be at least matching concurrency
