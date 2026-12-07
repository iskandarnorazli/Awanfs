Command: `python3 benchmarks/multistore_bench.py --stores AwanFS,MinIO,RustFS,Garage,SeaweedFS,HS5,VersityGW --ops PUT,GET --sizes 4KiB,16KiB,64KiB,1MiB,16MiB,64MiB,256MiB,1GiB --concurrencies 1,16,64 --cores 1,2,4 --runs 2 --duration 2 --driver warp --warp-bin .tmp/warp/warp --data-dir /home/runner/work/_temp --run-id 47664674400 --output /home/runner/work/_temp/multistore-s3.md --json-out /home/runner/work/_temp/multistore-s3.json` (run 47664674400)

# Multi-Store S3 Benchmark: AwanFS, MinIO, RustFS, Garage, SeaweedFS, HS5, VersityGW (2026-12-06T18:33:53Z)

- **Machine:** runnervm5g69j (Linux-7.0.0-1020-azure-x86_64-with-glibc2.43, 4 logical cores, 15.6 GB RAM, CPU: Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz)
- **Matrix:** `ops = PUT, GET`, `sizes = 4KiB, 16KiB, 64KiB, 1MiB, 16MiB, 64MiB, 256MiB, 1GiB`, `cores = 1, 2, 4`, `concurrencies = 1, 16, 64`
- **Protocol & Aggregation:** driver = `warp`, 2 alternating runs per cell (median reported), base phase = 2.0s (scaled up for >=16 MiB), seed = `42`, defaults-only per `AGENTS.md`.
- **Cells:** 798/1008 measured, 210 unmeasured.

## Store Defaults & Durability

| Store | Version | Documented Default | PUT waits for sync? | Notes |
|---|---|---|---|---|
| AwanFS | main (repo release build) | --durability=group (group commit, #29) | Yes | Concurrent PUTs share one fsync before 200 OK. |
| MinIO | RELEASE.2025-09-07T16-13-09Z | O_DSYNC / fdatasync | Yes | Syncs each PUT (O_DSYNC / fdatasync) before returning 200 OK. |
| RustFS | 1.0.5 | release defaults (durable) | Yes | Measured on Linux (measurements/2026-11-21-durability-probe.md, #334): 3.09 sync calls/PUT (618 syncs / 200 PUTs). |
| Garage | v2.5.0 | metadata_fsync = false, data_fsync = false (LMDB) | No | Default single-node config skips fsync on metadata and data blocks (cluster mode relies on replication); client uses AWS SigV4 (UNSIGNED-PAYLOAD). |
| SeaweedFS | 4.54 | weed mini (filer.conf fsync unset / false) | No | Default storage rule skips fsync on volume .dat/.idx and filer metadata unless fsync = true is configured. |
| HS5 | 1.5.0 | hs5 run (default commit, no --manual-commit, no --wal-mode) | Yes | Syncs data0 and index.lmdb before answering, batching commits up to 10 ms; Linux binaries only. |
| VersityGW | v1.11.0 | versitygw posix (default --fsync=false) | No | POSIX filesystem gateway; --fsync is off by default so PUTs write to page cache without fsync. |

## Wins & Unfavorable Rows

- **Unfavorable comparisons (competitor ops/s > AwanFS ops/s):** 71

### Unfavorable Rows (AwanFS < Competitor)

| Op | Size | Cores | Concurrency | AwanFS ops/s | AwanFS MiB/s | Competitor | Competitor ops/s | Competitor MiB/s | Competitor / AwanFS | Competitor syncs PUT? |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---|
| GET | 4KiB | 2 | 64 | 15,368 | 60.03 | HS5 | 15,803 | 61.73 | 1.03x | Yes |
| GET | 64KiB | 2 | 64 | 12,606 | 788 | HS5 | 12,759 | 797 | 1.01x | Yes |
| GET | 1MiB | 1 | 16 | 2,676 | 2,676 | VersityGW | 2,865 | 2,865 | 1.07x | No |
| GET | 1MiB | 1 | 64 | 2,680 | 2,680 | VersityGW | 2,995 | 2,995 | 1.12x | No |
| GET | 16MiB | 1 | 16 | 113 | 1,810 | VersityGW | 317 | 5,067 | 2.80x | No |
| GET | 16MiB | 1 | 64 | 109 | 1,745 | VersityGW | 310 | 4,958 | 2.84x | No |
| GET | 16MiB | 2 | 16 | 181 | 2,891 | VersityGW | 202 | 3,237 | 1.12x | No |
| GET | 16MiB | 2 | 64 | 175 | 2,796 | VersityGW | 201 | 3,209 | 1.15x | No |
| GET | 16MiB | 4 | 1 | 131 | 2,096 | HS5 | 138 | 2,207 | 1.05x | Yes |
| GET | 16MiB | 4 | 16 | 201 | 3,214 | VersityGW | 344 | 5,506 | 1.71x | No |
| GET | 16MiB | 4 | 64 | 189 | 3,020 | VersityGW | 341 | 5,457 | 1.81x | No |
| GET | 16MiB | 4 | 64 | 189 | 3,020 | HS5 | 193 | 3,081 | 1.02x | Yes |
| GET | 64MiB | 1 | 16 | 35.72 | 2,286 | VersityGW | 79.15 | 5,065 | 2.22x | No |
| GET | 64MiB | 4 | 1 | 35.62 | 2,280 | HS5 | 36.21 | 2,318 | 1.02x | Yes |
| GET | 64MiB | 4 | 16 | 54.87 | 3,512 | VersityGW | 89.19 | 5,708 | 1.63x | No |
| PUT | 4KiB | 1 | 1 | 1,359 | 5.31 | VersityGW | 1,505 | 5.88 | 1.11x | No |
| PUT | 4KiB | 2 | 1 | 1,360 | 5.31 | VersityGW | 1,577 | 6.16 | 1.16x | No |
| PUT | 4KiB | 4 | 1 | 1,352 | 5.28 | VersityGW | 1,475 | 5.76 | 1.09x | No |
| PUT | 16KiB | 1 | 1 | 1,224 | 19.12 | VersityGW | 1,396 | 21.81 | 1.14x | No |
| PUT | 16KiB | 2 | 1 | 1,231 | 19.24 | VersityGW | 1,334 | 20.85 | 1.08x | No |
| PUT | 64KiB | 1 | 1 | 893 | 55.83 | VersityGW | 1,045 | 65.30 | 1.17x | No |
| PUT | 64KiB | 2 | 1 | 907 | 56.67 | VersityGW | 1,021 | 63.81 | 1.13x | No |
| PUT | 64KiB | 2 | 1 | 907 | 56.67 | HS5 | 997 | 62.33 | 1.10x | Yes |
| PUT | 64KiB | 4 | 1 | 908 | 56.78 | HS5 | 998 | 62.34 | 1.10x | Yes |
| PUT | 64KiB | 4 | 1 | 908 | 56.78 | VersityGW | 983 | 61.44 | 1.08x | No |
| PUT | 64KiB | 4 | 16 | 3,417 | 214 | HS5 | 3,710 | 232 | 1.09x | Yes |
| PUT | 1MiB | 1 | 1 | 165 | 165 | HS5 | 233 | 233 | 1.42x | Yes |
| PUT | 1MiB | 1 | 1 | 165 | 165 | VersityGW | 222 | 222 | 1.35x | No |
| PUT | 1MiB | 1 | 1 | 165 | 165 | MinIO | 178 | 178 | 1.08x | Yes |
| PUT | 1MiB | 1 | 16 | 205 | 205 | HS5 | 299 | 299 | 1.46x | Yes |
| PUT | 1MiB | 1 | 16 | 205 | 205 | VersityGW | 247 | 247 | 1.20x | No |
| PUT | 1MiB | 1 | 64 | 202 | 202 | HS5 | 293 | 293 | 1.45x | Yes |
| PUT | 1MiB | 1 | 64 | 202 | 202 | VersityGW | 240 | 240 | 1.18x | No |
| PUT | 1MiB | 2 | 1 | 168 | 168 | HS5 | 330 | 330 | 1.96x | Yes |
| PUT | 1MiB | 2 | 1 | 168 | 168 | VersityGW | 230 | 230 | 1.37x | No |
| PUT | 1MiB | 2 | 1 | 168 | 168 | MinIO | 196 | 196 | 1.16x | Yes |
| PUT | 1MiB | 2 | 16 | 345 | 345 | HS5 | 429 | 429 | 1.24x | Yes |
| PUT | 1MiB | 2 | 16 | 345 | 345 | VersityGW | 405 | 405 | 1.17x | No |
| PUT | 1MiB | 2 | 64 | 339 | 339 | VersityGW | 425 | 425 | 1.26x | No |
| PUT | 1MiB | 2 | 64 | 339 | 339 | HS5 | 424 | 424 | 1.25x | Yes |
| PUT | 1MiB | 4 | 1 | 163 | 163 | HS5 | 319 | 319 | 1.96x | Yes |
| PUT | 1MiB | 4 | 1 | 163 | 163 | VersityGW | 226 | 226 | 1.39x | No |
| PUT | 1MiB | 4 | 1 | 163 | 163 | MinIO | 186 | 186 | 1.14x | Yes |
| PUT | 1MiB | 4 | 16 | 434 | 434 | VersityGW | 542 | 542 | 1.25x | No |
| PUT | 1MiB | 4 | 16 | 434 | 434 | HS5 | 435 | 435 | 1.00x | Yes |
| PUT | 1MiB | 4 | 64 | 427 | 427 | VersityGW | 528 | 528 | 1.24x | No |
| PUT | 1MiB | 4 | 64 | 427 | 427 | HS5 | 431 | 431 | 1.01x | Yes |
| PUT | 16MiB | 1 | 1 | 17.96 | 287 | HS5 | 19.33 | 309 | 1.08x | Yes |
| PUT | 16MiB | 1 | 16 | 18.09 | 289 | HS5 | 19.58 | 313 | 1.08x | Yes |
| PUT | 16MiB | 1 | 64 | 14.88 | 238 | HS5 | 17.60 | 282 | 1.18x | Yes |
| PUT | 16MiB | 1 | 64 | 14.88 | 238 | VersityGW | 17.09 | 273 | 1.15x | No |
| PUT | 16MiB | 2 | 1 | 20.26 | 324 | HS5 | 26.52 | 424 | 1.31x | Yes |
| PUT | 16MiB | 2 | 16 | 25.35 | 406 | HS5 | 25.41 | 407 | 1.00x | Yes |
| PUT | 16MiB | 2 | 64 | 22.66 | 363 | VersityGW | 27.35 | 438 | 1.21x | No |
| PUT | 16MiB | 4 | 1 | 19.99 | 320 | HS5 | 26.49 | 424 | 1.33x | Yes |
| PUT | 16MiB | 4 | 16 | 25.38 | 406 | VersityGW | 33.18 | 531 | 1.31x | No |
| PUT | 16MiB | 4 | 64 | 24.12 | 386 | VersityGW | 37.88 | 606 | 1.57x | No |
| PUT | 16MiB | 4 | 64 | 24.12 | 386 | HS5 | 24.83 | 397 | 1.03x | Yes |
| PUT | 64MiB | 1 | 1 | 4.85 | 310 | HS5 | 4.99 | 320 | 1.03x | Yes |
| PUT | 64MiB | 1 | 16 | 3.42 | 219 | HS5 | 4.52 | 289 | 1.32x | Yes |
| PUT | 64MiB | 1 | 16 | 3.42 | 219 | MinIO | 3.85 | 247 | 1.13x | Yes |
| PUT | 64MiB | 2 | 1 | 6.48 | 415 | HS5 | 6.49 | 415 | 1.00x | Yes |
| PUT | 64MiB | 2 | 16 | 5.11 | 327 | VersityGW | 5.94 | 380 | 1.16x | No |
| PUT | 64MiB | 2 | 16 | 5.11 | 327 | HS5 | 5.66 | 362 | 1.11x | Yes |
| PUT | 64MiB | 2 | 16 | 5.11 | 327 | MinIO | 5.22 | 334 | 1.02x | Yes |
| PUT | 64MiB | 4 | 1 | 6.48 | 415 | VersityGW | 7.29 | 466 | 1.12x | No |
| PUT | 64MiB | 4 | 16 | 5.73 | 367 | VersityGW | 8.47 | 542 | 1.48x | No |
| PUT | 64MiB | 4 | 16 | 5.73 | 367 | HS5 | 6.08 | 389 | 1.06x | Yes |
| PUT | 256MiB | 1 | 1 | 1.21 | 310 | HS5 | 1.28 | 328 | 1.06x | Yes |
| PUT | 256MiB | 4 | 1 | 1.59 | 407 | VersityGW | 1.92 | 492 | 1.21x | No |
| PUT | 1GiB | 1 | 1 | 0.30 | 310 | HS5 | 0.32 | 330 | 1.06x | Yes |

## All Cells

| Store | Op | Size | Cores | Concurrency | ops/s | MiB/s | P50 (ms) | P99 (ms) | CPU % | Status |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| AwanFS | PUT | 4KiB | 1 | 1 | 1,359 | 5.31 | 0.69 | 1.47 | 13.0% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 1 | 16 | 5,585 | 21.82 | 2.71 | 6.27 | 35.1% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 1 | 64 | 6,138 | 23.97 | 10.04 | 18.07 | 38.1% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 2 | 1 | 1,360 | 5.31 | 0.69 | 1.51 | 14.5% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 2 | 16 | 7,402 | 28.91 | 1.93 | 5.70 | 50.4% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 2 | 64 | 8,998 | 35.15 | 5.79 | 21.39 | 57.3% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 4 | 1 | 1,352 | 5.28 | 0.70 | 1.53 | 15.1% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 4 | 16 | 6,608 | 25.81 | 2.14 | 6.27 | 47.8% | measured (2/2 runs) |
| AwanFS | PUT | 4KiB | 4 | 64 | 9,079 | 35.47 | 6.28 | 18.05 | 55.7% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 1 | 1 | 1,224 | 19.12 | 0.77 | 1.70 | 14.0% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 1 | 16 | 4,332 | 67.69 | 3.59 | 7.26 | 37.0% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 1 | 64 | 4,553 | 71.14 | 13.47 | 21.33 | 38.5% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 2 | 1 | 1,231 | 19.24 | 0.76 | 1.65 | 16.5% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 2 | 16 | 6,082 | 95.03 | 2.36 | 6.79 | 54.1% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 2 | 64 | 7,429 | 116 | 7.31 | 24.06 | 63.9% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 4 | 1 | 1,248 | 19.49 | 0.76 | 1.75 | 16.6% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 4 | 16 | 5,627 | 87.92 | 2.53 | 6.83 | 53.4% | measured (2/2 runs) |
| AwanFS | PUT | 16KiB | 4 | 64 | 7,399 | 116 | 7.81 | 21.07 | 64.4% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 1 | 1 | 893 | 55.83 | 1.07 | 2.13 | 17.9% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 1 | 16 | 2,112 | 132 | 7.60 | 11.51 | 38.9% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 1 | 64 | 2,045 | 128 | 29.79 | 50.74 | 39.1% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 2 | 1 | 907 | 56.67 | 1.05 | 2.20 | 19.5% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 2 | 16 | 3,577 | 224 | 4.24 | 9.29 | 68.7% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 2 | 64 | 4,105 | 257 | 15.08 | 30.77 | 74.5% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 4 | 1 | 908 | 56.78 | 1.05 | 2.43 | 20.9% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 4 | 16 | 3,417 | 214 | 4.38 | 9.42 | 71.1% | measured (2/2 runs) |
| AwanFS | PUT | 64KiB | 4 | 64 | 4,197 | 262 | 14.23 | 33.47 | 79.1% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 1 | 1 | 165 | 165 | 6.03 | 8.52 | 27.7% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 1 | 16 | 205 | 205 | 75.76 | 145.15 | 39.7% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 1 | 64 | 202 | 202 | 298.77 | 582.42 | 41.5% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 2 | 1 | 168 | 168 | 5.95 | 7.66 | 29.9% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 2 | 16 | 345 | 345 | 45.67 | 75.62 | 78.3% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 2 | 64 | 339 | 339 | 183.44 | 417.13 | 80.3% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 4 | 1 | 163 | 163 | 6.10 | 8.02 | 30.6% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 4 | 16 | 434 | 434 | 35.89 | 67.39 | 98.3% | measured (2/2 runs) |
| AwanFS | PUT | 1MiB | 4 | 64 | 427 | 427 | 142.53 | 311.96 | 101.4% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 1 | 1 | 17.96 | 287 | 55.59 | 61.07 | 45.5% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 1 | 16 | 18.09 | 289 | 879.05 | 1166.39 | 53.1% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 1 | 64 | 14.88 | 238 | 4338.59 | 4367.94 | 48.3% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 2 | 1 | 20.26 | 324 | 49.32 | 51.75 | 53.2% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 2 | 16 | 25.35 | 406 | 616.46 | 1131.17 | 86.3% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 2 | 64 | 22.66 | 363 | 2570.46 | 4222.15 | 86.1% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 4 | 1 | 19.99 | 320 | 49.88 | 53.59 | 52.5% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 4 | 16 | 25.38 | 406 | 657.05 | 1004.29 | 85.3% | measured (2/2 runs) |
| AwanFS | PUT | 16MiB | 4 | 64 | 24.12 | 386 | 2589.67 | 3887.82 | 89.4% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 1 | 1 | 4.85 | 310 | 206.27 | 212.95 | 55.5% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 1 | 16 | 3.42 | 219 | 4974.90 | 5047.27 | 45.5% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 64MiB | 2 | 1 | 6.48 | 415 | 152.80 | 205.76 | 87.0% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 2 | 16 | 5.11 | 327 | 2947.55 | 3714.77 | 86.9% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 64MiB | 4 | 1 | 6.48 | 415 | 151.04 | 205.51 | 87.0% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 4 | 16 | 5.73 | 367 | 2785.50 | 3273.96 | 95.2% | measured (2/2 runs) |
| AwanFS | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 1 | 1 | 1.21 | 310 | 829.92 | 835.47 | 67.3% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 2 | 1 | 1.59 | 407 | 648.99 | 662.42 | 101.4% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 4 | 1 | 1.59 | 407 | 649.06 | 657.69 | 100.1% | measured (2/2 runs) |
| AwanFS | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 1GiB | 1 | 1 | 0.30 | 310 | 3313.84 | 3315.43 | 80.5% | measured (2/2 runs) |
| AwanFS | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 1GiB | 2 | 1 | 0.39 | 400 | 2599.21 | 2606.74 | 120.0% | measured (2/2 runs) |
| AwanFS | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 1GiB | 4 | 1 | 0.39 | 400 | 2596.90 | 2606.23 | 118.2% | measured (2/2 runs) |
| AwanFS | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 4KiB | 1 | 1 | 4,460 | 17.42 | 0.21 | 0.41 | 16.1% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 1 | 16 | 15,313 | 59.82 | 0.93 | 3.93 | 36.0% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 1 | 64 | 14,695 | 57.40 | 4.05 | 13.82 | 37.0% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 2 | 1 | 5,288 | 20.65 | 0.18 | 0.32 | 15.5% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 2 | 16 | 15,512 | 60.59 | 0.87 | 4.28 | 41.5% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 2 | 64 | 15,368 | 60.03 | 3.61 | 16.89 | 42.9% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 4 | 1 | 4,457 | 17.41 | 0.22 | 0.29 | 17.8% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 4 | 16 | 16,715 | 65.29 | 0.79 | 3.81 | 47.2% | measured (2/2 runs) |
| AwanFS | GET | 4KiB | 4 | 64 | 18,215 | 71.15 | 2.91 | 14.16 | 48.0% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 1 | 1 | 4,357 | 68.08 | 0.22 | 0.33 | 16.6% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 1 | 16 | 14,267 | 223 | 1.03 | 3.85 | 36.9% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 1 | 64 | 13,477 | 211 | 4.52 | 14.04 | 37.8% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 2 | 1 | 4,947 | 77.30 | 0.19 | 0.39 | 15.9% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 2 | 16 | 14,939 | 233 | 0.91 | 4.37 | 44.1% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 2 | 64 | 14,973 | 234 | 3.73 | 17.33 | 45.3% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 4 | 1 | 4,315 | 67.42 | 0.22 | 0.30 | 18.1% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 4 | 16 | 15,947 | 249 | 0.83 | 3.82 | 48.4% | measured (2/2 runs) |
| AwanFS | GET | 16KiB | 4 | 64 | 17,264 | 270 | 3.11 | 14.06 | 50.2% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 1 | 1 | 3,758 | 235 | 0.26 | 0.38 | 17.6% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 1 | 16 | 11,491 | 718 | 1.32 | 4.21 | 38.4% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 1 | 64 | 10,640 | 665 | 5.91 | 15.39 | 38.9% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 2 | 1 | 4,056 | 254 | 0.24 | 0.35 | 16.2% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 2 | 16 | 12,531 | 783 | 1.10 | 4.72 | 47.0% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 2 | 64 | 12,606 | 788 | 4.83 | 19.05 | 49.0% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 4 | 1 | 3,734 | 233 | 0.26 | 0.35 | 19.0% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 4 | 16 | 13,435 | 840 | 1.01 | 4.19 | 52.2% | measured (2/2 runs) |
| AwanFS | GET | 64KiB | 4 | 64 | 13,954 | 872 | 3.93 | 16.10 | 54.9% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 1 | 1 | 1,505 | 1,505 | 0.65 | 0.82 | 33.3% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 1 | 16 | 2,676 | 2,676 | 6.29 | 8.86 | 50.7% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 1 | 64 | 2,680 | 2,680 | 24.32 | 26.59 | 51.0% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 2 | 1 | 1,672 | 1,672 | 0.59 | 0.77 | 32.4% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 2 | 16 | 3,261 | 3,261 | 4.21 | 13.72 | 68.7% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 2 | 64 | 2,895 | 2,895 | 20.86 | 44.27 | 61.7% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 4 | 1 | 1,602 | 1,602 | 0.61 | 0.79 | 36.2% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 4 | 16 | 3,806 | 3,806 | 3.81 | 11.25 | 78.6% | measured (2/2 runs) |
| AwanFS | GET | 1MiB | 4 | 64 | 3,524 | 3,524 | 16.02 | 51.57 | 77.8% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 1 | 1 | 121 | 1,929 | 8.26 | 10.48 | 46.9% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 1 | 16 | 113 | 1,810 | 137.85 | 257.14 | 56.2% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 1 | 64 | 109 | 1,745 | 523.46 | 1120.77 | 62.8% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 2 | 1 | 170 | 2,715 | 5.77 | 8.45 | 71.8% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 2 | 16 | 181 | 2,891 | 86.71 | 159.36 | 105.7% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 2 | 64 | 175 | 2,796 | 349.64 | 702.27 | 116.8% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 4 | 1 | 131 | 2,096 | 7.70 | 9.17 | 53.2% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 4 | 16 | 201 | 3,214 | 77.73 | 133.47 | 113.7% | measured (2/2 runs) |
| AwanFS | GET | 16MiB | 4 | 64 | 189 | 3,020 | 326.58 | 610.20 | 120.3% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 1 | 1 | 34.02 | 2,177 | 29.07 | 38.71 | 54.5% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 1 | 16 | 35.72 | 2,286 | 418.83 | 1226.28 | 61.5% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 64MiB | 2 | 1 | 49.41 | 3,162 | 19.84 | 29.59 | 86.1% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 2 | 16 | 59.15 | 3,786 | 254.07 | 578.40 | 116.8% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 64MiB | 4 | 1 | 35.62 | 2,280 | 28.56 | 44.36 | 62.1% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 4 | 16 | 54.87 | 3,512 | 288.16 | 452.06 | 121.8% | measured (2/2 runs) |
| AwanFS | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 1 | 1 | 8.57 | 2,195 | 116.15 | 147.33 | 61.9% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 2 | 1 | 12.91 | 3,306 | 75.27 | 145.77 | 104.7% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 4 | 1 | 9.57 | 2,449 | 104.28 | 133.93 | 78.1% | measured (2/2 runs) |
| AwanFS | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 1GiB | 1 | 1 | 2.16 | 2,210 | 464.40 | 511.52 | 76.9% | measured (2/2 runs) |
| AwanFS | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 1GiB | 2 | 1 | 3.37 | 3,447 | 293.65 | 392.02 | 130.4% | measured (2/2 runs) |
| AwanFS | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 1GiB | 4 | 1 | 2.48 | 2,542 | 402.54 | 464.05 | 102.5% | measured (2/2 runs) |
| AwanFS | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| AwanFS | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 4KiB | 1 | 1 | 797 | 3.11 | 1.16 | 3.96 | 25.2% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 1 | 16 | 990 | 3.87 | 15.67 | 29.99 | 28.2% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 1 | 64 | 927 | 3.62 | 64.51 | 463.56 | 27.2% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 2 | 1 | 768 | 3.00 | 1.22 | 3.45 | 31.2% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 2 | 16 | 1,647 | 6.43 | 9.04 | 26.16 | 56.3% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 2 | 64 | 1,709 | 6.68 | 32.94 | 265.92 | 57.7% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 4 | 1 | 789 | 3.08 | 1.22 | 2.49 | 33.1% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 4 | 16 | 2,485 | 9.71 | 5.91 | 15.41 | 94.6% | measured (2/2 runs) |
| MinIO | PUT | 4KiB | 4 | 64 | 2,594 | 10.13 | 23.36 | 58.89 | 96.5% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 1 | 1 | 805 | 12.58 | 1.15 | 4.09 | 25.6% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 1 | 16 | 892 | 13.93 | 17.53 | 34.93 | 28.5% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 1 | 64 | 882 | 13.78 | 67.91 | 319.39 | 28.0% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 2 | 1 | 744 | 11.63 | 1.28 | 3.24 | 31.1% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 2 | 16 | 1,555 | 24.30 | 9.46 | 28.16 | 58.5% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 2 | 64 | 1,598 | 24.97 | 36.28 | 208.68 | 58.7% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 4 | 1 | 765 | 11.95 | 1.26 | 2.50 | 32.5% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 4 | 16 | 2,299 | 35.91 | 6.39 | 17.14 | 94.3% | measured (2/2 runs) |
| MinIO | PUT | 16KiB | 4 | 64 | 2,378 | 37.15 | 24.98 | 65.06 | 95.9% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 1 | 1 | 609 | 38.04 | 1.49 | 6.73 | 30.9% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 1 | 16 | 669 | 41.80 | 19.52 | 72.14 | 31.3% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 1 | 64 | 654 | 40.89 | 89.30 | 257.07 | 30.8% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 2 | 1 | 622 | 38.85 | 1.51 | 4.11 | 37.6% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 2 | 16 | 1,152 | 71.98 | 13.10 | 39.18 | 63.3% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 2 | 64 | 1,205 | 75.31 | 38.35 | 307.48 | 64.6% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 4 | 1 | 632 | 39.50 | 1.51 | 3.22 | 41.2% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 4 | 16 | 1,716 | 107 | 8.30 | 27.38 | 91.2% | measured (2/2 runs) |
| MinIO | PUT | 64KiB | 4 | 64 | 1,746 | 109 | 25.61 | 155.96 | 92.5% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 1 | 1 | 178 | 178 | 5.47 | 9.46 | 31.6% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 1 | 16 | 199 | 199 | 76.53 | 129.10 | 33.0% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 1 | 64 | 196 | 196 | 321.87 | 464.44 | 34.5% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 2 | 1 | 196 | 196 | 5.05 | 7.59 | 39.6% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 2 | 16 | 325 | 325 | 48.84 | 85.53 | 68.8% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 2 | 64 | 334 | 334 | 183.76 | 312.13 | 69.0% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 4 | 1 | 186 | 186 | 5.31 | 7.04 | 41.4% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 4 | 16 | 403 | 403 | 39.59 | 79.67 | 87.4% | measured (2/2 runs) |
| MinIO | PUT | 1MiB | 4 | 64 | 392 | 392 | 148.39 | 462.48 | 88.4% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 1 | 1 | 17.38 | 278 | 56.89 | 77.58 | 46.1% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 1 | 16 | 15.46 | 247 | 980.63 | 2129.62 | 47.4% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 1 | 64 | 14.35 | 230 | 3549.11 | 5874.86 | 53.9% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 2 | 1 | 18.92 | 303 | 52.36 | 80.61 | 54.1% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 2 | 16 | 24.25 | 388 | 627.43 | 1415.61 | 86.4% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 2 | 64 | 20.00 | 320 | 3056.84 | 4524.60 | 84.6% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 4 | 1 | 18.76 | 300 | 53.05 | 65.33 | 54.1% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 4 | 16 | 24.32 | 389 | 664.49 | 1131.06 | 89.7% | measured (2/2 runs) |
| MinIO | PUT | 16MiB | 4 | 64 | 20.32 | 325 | 3405.97 | 4080.72 | 82.7% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 1 | 1 | 4.22 | 270 | 234.82 | 277.58 | 53.4% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 1 | 16 | 3.85 | 247 | 4249.88 | 4502.62 | 52.7% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 64MiB | 2 | 1 | 6.30 | 403 | 153.14 | 199.69 | 94.9% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 2 | 16 | 5.22 | 334 | 2826.74 | 3596.53 | 96.3% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 64MiB | 4 | 1 | 6.38 | 408 | 157.80 | 206.52 | 97.7% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 4 | 16 | 5.15 | 330 | 3116.75 | 3297.36 | 97.5% | measured (2/2 runs) |
| MinIO | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 1 | 1 | 1.07 | 273 | 937.04 | 983.44 | 63.8% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 2 | 1 | 1.56 | 400 | 644.37 | 687.80 | 110.9% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 4 | 1 | 1.58 | 403 | 648.40 | 665.03 | 113.0% | measured (2/2 runs) |
| MinIO | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 1GiB | 1 | 1 | 0.27 | 275 | 3752.46 | 3752.46 | 77.6% | measured (2/2 runs) |
| MinIO | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 1GiB | 2 | 1 | 0.39 | 397 | 2614.03 | 2632.40 | 129.6% | measured (2/2 runs) |
| MinIO | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 1GiB | 4 | 1 | 0.39 | 397 | 2599.03 | 2646.27 | 131.2% | measured (2/2 runs) |
| MinIO | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 4KiB | 1 | 1 | 2,102 | 8.21 | 0.45 | 0.93 | 33.0% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 1 | 16 | 2,678 | 10.46 | 5.58 | 14.43 | 40.9% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 1 | 64 | 2,719 | 10.62 | 23.22 | 48.94 | 41.4% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 2 | 1 | 1,789 | 6.99 | 0.53 | 1.04 | 40.4% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 2 | 16 | 4,344 | 16.97 | 3.31 | 11.32 | 79.0% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 2 | 64 | 4,397 | 17.18 | 13.03 | 37.01 | 80.6% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 4 | 1 | 1,741 | 6.80 | 0.56 | 0.77 | 42.4% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 4 | 16 | 5,754 | 22.48 | 2.50 | 8.39 | 111.7% | measured (2/2 runs) |
| MinIO | GET | 4KiB | 4 | 64 | 5,953 | 23.25 | 9.20 | 34.05 | 114.5% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 1 | 1 | 1,973 | 30.84 | 0.48 | 1.15 | 32.8% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 1 | 16 | 2,630 | 41.09 | 5.64 | 15.06 | 41.2% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 1 | 64 | 2,576 | 40.24 | 24.52 | 57.85 | 42.3% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 2 | 1 | 1,723 | 26.92 | 0.55 | 1.33 | 41.0% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 2 | 16 | 4,172 | 65.18 | 3.39 | 12.59 | 79.1% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 2 | 64 | 4,147 | 64.80 | 13.80 | 38.48 | 82.3% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 4 | 1 | 1,686 | 26.35 | 0.58 | 0.86 | 42.9% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 4 | 16 | 5,484 | 85.69 | 2.60 | 8.96 | 111.6% | measured (2/2 runs) |
| MinIO | GET | 16KiB | 4 | 64 | 5,706 | 89.15 | 9.70 | 36.81 | 117.7% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 1 | 1 | 1,684 | 105 | 0.54 | 1.74 | 36.8% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 1 | 16 | 2,170 | 136 | 6.63 | 18.93 | 43.5% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 1 | 64 | 2,176 | 136 | 28.45 | 68.07 | 41.2% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 2 | 1 | 1,517 | 94.81 | 0.61 | 2.00 | 47.5% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 2 | 16 | 3,387 | 212 | 4.12 | 14.85 | 83.8% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 2 | 64 | 3,365 | 210 | 16.54 | 49.87 | 83.8% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 4 | 1 | 1,538 | 96.12 | 0.63 | 1.03 | 51.0% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 4 | 16 | 4,677 | 292 | 3.01 | 10.82 | 116.2% | measured (2/2 runs) |
| MinIO | GET | 64KiB | 4 | 64 | 4,753 | 297 | 11.62 | 43.21 | 119.1% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 1 | 1 | 706 | 706 | 1.29 | 3.93 | 43.8% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 1 | 16 | 815 | 815 | 19.22 | 44.63 | 49.1% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 1 | 64 | 810 | 810 | 71.80 | 161.84 | 50.1% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 2 | 1 | 680 | 680 | 1.36 | 4.16 | 51.9% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 2 | 16 | 1,290 | 1,290 | 11.40 | 32.27 | 90.9% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 2 | 64 | 1,266 | 1,266 | 47.77 | 107.03 | 92.8% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 4 | 1 | 685 | 685 | 1.38 | 2.43 | 60.7% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 4 | 16 | 1,809 | 1,809 | 7.79 | 26.63 | 122.2% | measured (2/2 runs) |
| MinIO | GET | 1MiB | 4 | 64 | 1,719 | 1,719 | 34.08 | 90.58 | 120.2% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 1 | 1 | 98.62 | 1,578 | 9.93 | 15.76 | 50.8% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 1 | 16 | 104 | 1,670 | 150.97 | 245.78 | 54.4% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 1 | 64 | 107 | 1,707 | 589.09 | 951.58 | 63.2% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 2 | 1 | 108 | 1,722 | 9.20 | 13.71 | 61.2% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 2 | 16 | 157 | 2,505 | 94.55 | 210.90 | 103.7% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 2 | 64 | 156 | 2,498 | 374.07 | 938.19 | 111.0% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 4 | 1 | 73.29 | 1,173 | 10.16 | 12.67 | 61.9% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 4 | 16 | 193 | 3,086 | 81.23 | 142.96 | 119.2% | measured (2/2 runs) |
| MinIO | GET | 16MiB | 4 | 64 | 188 | 3,014 | 324.89 | 605.30 | 121.9% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 1 | 1 | 25.52 | 1,633 | 38.64 | 60.80 | 60.4% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 1 | 16 | 25.53 | 1,634 | 575.89 | 1317.32 | 67.1% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 64MiB | 2 | 1 | 28.07 | 1,796 | 35.37 | 51.93 | 77.8% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 2 | 16 | 39.27 | 2,513 | 397.01 | 638.64 | 118.8% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 64MiB | 4 | 1 | 25.90 | 1,658 | 38.35 | 51.45 | 77.5% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 4 | 16 | 49.32 | 3,157 | 318.89 | 474.42 | 134.2% | measured (2/2 runs) |
| MinIO | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 1 | 1 | 6.56 | 1,681 | 150.15 | 184.74 | 70.9% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 2 | 1 | 7.23 | 1,852 | 136.51 | 156.18 | 94.2% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 4 | 1 | 6.69 | 1,712 | 148.80 | 162.80 | 92.4% | measured (2/2 runs) |
| MinIO | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 1GiB | 1 | 1 | 1.63 | 1,668 | 614.75 | 644.57 | 84.3% | measured (2/2 runs) |
| MinIO | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 1GiB | 2 | 1 | 1.81 | 1,856 | 552.82 | 572.64 | 115.9% | measured (2/2 runs) |
| MinIO | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 1GiB | 4 | 1 | 1.69 | 1,729 | 592.54 | 601.90 | 114.4% | measured (2/2 runs) |
| MinIO | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| MinIO | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 4KiB | 1 | 1 | 750 | 2.93 | 1.30 | 2.38 | 25.0% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 1 | 16 | 1,257 | 4.91 | 12.35 | 23.63 | 39.1% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 1 | 64 | 1,208 | 4.72 | 50.90 | 91.13 | 39.5% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 2 | 1 | 733 | 2.86 | 1.33 | 2.27 | 26.9% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 2 | 16 | 2,079 | 8.12 | 7.55 | 13.54 | 74.5% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 2 | 64 | 2,101 | 8.21 | 29.77 | 52.21 | 77.4% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 4 | 1 | 717 | 2.80 | 1.35 | 2.53 | 27.3% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 4 | 16 | 2,501 | 9.77 | 6.20 | 11.28 | 91.8% | measured (2/2 runs) |
| RustFS | PUT | 4KiB | 4 | 64 | 2,597 | 10.15 | 24.23 | 31.65 | 97.4% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 1 | 1 | 684 | 10.69 | 1.42 | 2.39 | 25.5% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 1 | 16 | 1,104 | 17.25 | 14.08 | 26.84 | 39.8% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 1 | 64 | 1,054 | 16.47 | 58.78 | 101.48 | 40.1% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 2 | 1 | 676 | 10.56 | 1.43 | 2.15 | 27.1% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 2 | 16 | 1,924 | 30.07 | 8.09 | 15.01 | 75.5% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 2 | 64 | 1,945 | 30.39 | 31.98 | 54.86 | 78.6% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 4 | 1 | 684 | 10.68 | 1.42 | 2.74 | 28.2% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 4 | 16 | 2,374 | 37.09 | 6.52 | 11.53 | 94.4% | measured (2/2 runs) |
| RustFS | PUT | 16KiB | 4 | 64 | 2,455 | 38.37 | 25.75 | 32.88 | 99.6% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 1 | 1 | 577 | 36.07 | 1.68 | 3.11 | 26.3% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 1 | 16 | 884 | 55.24 | 17.72 | 32.37 | 39.9% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 1 | 64 | 869 | 54.30 | 72.05 | 128.19 | 40.3% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 2 | 1 | 590 | 36.87 | 1.64 | 2.92 | 27.7% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 2 | 16 | 1,553 | 97.05 | 9.95 | 18.55 | 76.1% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 2 | 64 | 1,547 | 96.69 | 40.21 | 71.85 | 78.1% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 4 | 1 | 589 | 36.81 | 1.64 | 3.01 | 29.1% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 4 | 16 | 1,964 | 123 | 7.87 | 14.35 | 97.8% | measured (2/2 runs) |
| RustFS | PUT | 64KiB | 4 | 64 | 2,041 | 128 | 31.01 | 41.17 | 103.8% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 1 | 1 | 129 | 129 | 7.68 | 9.61 | 33.2% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 1 | 16 | 148 | 148 | 104.85 | 193.93 | 40.4% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 1 | 64 | 148 | 148 | 409.00 | 902.15 | 41.1% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 2 | 1 | 133 | 133 | 7.44 | 9.26 | 37.0% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 2 | 16 | 248 | 248 | 63.72 | 107.50 | 78.4% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 2 | 64 | 238 | 238 | 261.66 | 469.93 | 80.1% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 4 | 1 | 132 | 132 | 7.46 | 9.40 | 37.3% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 4 | 16 | 361 | 361 | 43.64 | 75.86 | 114.5% | measured (2/2 runs) |
| RustFS | PUT | 1MiB | 4 | 64 | 364 | 364 | 164.36 | 333.26 | 121.0% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 1 | 1 | 11.68 | 187 | 85.61 | 97.07 | 46.9% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 1 | 16 | 12.28 | 197 | 1149.89 | 2340.59 | 53.3% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 1 | 64 | 12.04 | 193 | 5057.29 | 6426.15 | 67.8% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 2 | 1 | 11.67 | 187 | 85.47 | 90.90 | 50.0% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 2 | 16 | 19.77 | 316 | 693.04 | 1568.31 | 101.6% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 2 | 64 | 19.08 | 305 | 2781.83 | 5128.30 | 122.7% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 4 | 1 | 11.54 | 185 | 86.08 | 91.79 | 49.6% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 4 | 16 | 24.54 | 393 | 648.62 | 1126.38 | 123.5% | measured (2/2 runs) |
| RustFS | PUT | 16MiB | 4 | 64 | 22.11 | 354 | 2660.43 | 4393.05 | 132.7% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 1 | 1 | 3.19 | 204 | 313.50 | 334.60 | 56.5% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 1 | 16 | 2.50 | 160 | 6392.92 | 6400.13 | 55.5% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 64MiB | 2 | 1 | 4.94 | 316 | 202.50 | 210.63 | 105.4% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 2 | 16 | 4.17 | 267 | 3771.93 | 4400.02 | 100.9% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 64MiB | 4 | 1 | 6.28 | 402 | 153.18 | 205.90 | 134.3% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 4 | 16 | 4.78 | 306 | 3473.31 | 3621.83 | 130.3% | measured (2/2 runs) |
| RustFS | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 1 | 1 | 0.82 | 209 | 1230.03 | 1245.60 | 67.9% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 2 | 1 | 1.30 | 334 | 765.53 | 780.10 | 129.0% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 4 | 1 | 1.56 | 399 | 648.78 | 686.40 | 155.1% | measured (2/2 runs) |
| RustFS | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 1GiB | 1 | 1 | 0.21 | 213 | 4834.54 | 4834.54 | 82.1% | measured (2/2 runs) |
| RustFS | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 1GiB | 2 | 1 | 0.33 | 341 | 3000.92 | 3015.96 | 159.9% | measured (2/2 runs) |
| RustFS | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 1GiB | 4 | 1 | 0.38 | 394 | 2643.88 | 2649.20 | 181.5% | measured (2/2 runs) |
| RustFS | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 4KiB | 1 | 1 | 2,984 | 11.66 | 0.32 | 0.59 | 26.4% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 1 | 16 | 4,692 | 18.33 | 2.98 | 12.29 | 41.9% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 1 | 64 | 4,627 | 18.07 | 13.24 | 27.44 | 42.1% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 2 | 1 | 3,058 | 11.94 | 0.31 | 0.54 | 25.2% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 2 | 16 | 8,758 | 34.21 | 1.70 | 5.56 | 76.3% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 2 | 64 | 8,889 | 34.72 | 6.86 | 19.64 | 78.4% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 4 | 1 | 2,802 | 10.94 | 0.34 | 0.54 | 27.4% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 4 | 16 | 9,774 | 38.18 | 1.50 | 4.79 | 87.0% | measured (2/2 runs) |
| RustFS | GET | 4KiB | 4 | 64 | 10,526 | 41.12 | 5.35 | 19.91 | 92.4% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 1 | 1 | 2,830 | 44.21 | 0.34 | 0.55 | 27.6% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 1 | 16 | 4,457 | 69.65 | 3.11 | 12.40 | 42.2% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 1 | 64 | 4,355 | 68.05 | 14.14 | 29.07 | 42.6% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 2 | 1 | 2,934 | 45.84 | 0.32 | 0.57 | 25.3% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 2 | 16 | 8,652 | 135 | 1.72 | 5.62 | 76.5% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 2 | 64 | 8,922 | 139 | 6.85 | 18.19 | 79.6% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 4 | 1 | 2,752 | 43.00 | 0.35 | 0.56 | 28.1% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 4 | 16 | 9,478 | 148 | 1.54 | 4.95 | 88.0% | measured (2/2 runs) |
| RustFS | GET | 16KiB | 4 | 64 | 10,247 | 160 | 5.49 | 20.44 | 93.9% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 1 | 1 | 2,539 | 159 | 0.38 | 0.65 | 28.0% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 1 | 16 | 4,089 | 256 | 3.38 | 12.77 | 42.6% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 1 | 64 | 3,985 | 249 | 15.31 | 31.73 | 42.9% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 2 | 1 | 2,725 | 170 | 0.35 | 0.62 | 25.9% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 2 | 16 | 7,860 | 491 | 1.90 | 5.94 | 77.0% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 2 | 64 | 8,040 | 502 | 7.58 | 19.35 | 80.4% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 4 | 1 | 2,523 | 158 | 0.38 | 0.63 | 28.1% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 4 | 16 | 8,710 | 544 | 1.68 | 5.21 | 86.9% | measured (2/2 runs) |
| RustFS | GET | 64KiB | 4 | 64 | 9,181 | 574 | 6.05 | 23.05 | 91.5% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 1 | 1 | 492 | 492 | 1.99 | 2.73 | 49.0% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 1 | 16 | 520 | 520 | 29.90 | 56.37 | 55.5% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 1 | 64 | 509 | 509 | 124.45 | 217.65 | 55.9% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 2 | 1 | 347 | 347 | 1.99 | 2.92 | 52.2% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 2 | 16 | 868 | 868 | 18.05 | 32.99 | 98.5% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 2 | 64 | 826 | 826 | 77.50 | 127.59 | 100.0% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 4 | 1 | 468 | 468 | 2.10 | 2.82 | 53.0% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 4 | 16 | 1,290 | 1,290 | 11.86 | 24.22 | 142.2% | measured (2/2 runs) |
| RustFS | GET | 1MiB | 4 | 64 | 1,266 | 1,266 | 49.85 | 95.64 | 144.1% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 1 | 1 | 38.42 | 615 | 26.01 | 29.69 | 53.5% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 1 | 16 | 35.27 | 564 | 430.04 | 755.98 | 59.9% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 1 | 64 | 35.71 | 571 | 1688.58 | 2449.90 | 75.5% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 2 | 1 | 45.84 | 733 | 21.90 | 24.55 | 66.9% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 2 | 16 | 58.01 | 928 | 267.45 | 456.41 | 112.5% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 2 | 64 | 56.86 | 910 | 1028.06 | 1753.43 | 136.9% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 4 | 1 | 47.52 | 760 | 21.03 | 24.54 | 66.7% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 4 | 16 | 91.28 | 1,460 | 170.51 | 297.08 | 169.9% | measured (2/2 runs) |
| RustFS | GET | 16MiB | 4 | 64 | 89.89 | 1,438 | 677.55 | 1134.73 | 184.5% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 1 | 1 | 8.65 | 554 | 115.80 | 123.27 | 62.8% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 1 | 16 | 3.49 | 223 | 1779.76 | 5644.49 | 75.3% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 64MiB | 2 | 1 | 12.41 | 794 | 80.92 | 85.07 | 101.5% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 2 | 16 | 14.06 | 900 | 1115.60 | 1424.31 | 129.8% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 64MiB | 4 | 1 | 13.20 | 845 | 75.86 | 84.88 | 103.2% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 4 | 16 | 22.73 | 1,455 | 690.31 | 1007.13 | 189.5% | measured (2/2 runs) |
| RustFS | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 1 | 1 | 2.29 | 587 | 437.39 | 453.13 | 73.3% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 2 | 1 | 3.45 | 882 | 291.00 | 298.88 | 127.2% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 4 | 1 | 4.15 | 1,061 | 240.80 | 260.57 | 141.0% | measured (2/2 runs) |
| RustFS | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 1GiB | 1 | 1 | 0.59 | 604 | 1694.37 | 1725.91 | 87.7% | measured (2/2 runs) |
| RustFS | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 1GiB | 2 | 1 | 0.88 | 900 | 1145.51 | 1164.57 | 158.5% | measured (2/2 runs) |
| RustFS | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 1GiB | 4 | 1 | 1.09 | 1,118 | 919.93 | 944.61 | 179.4% | measured (2/2 runs) |
| RustFS | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| RustFS | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 4KiB | 1 | 1 | 818 | 3.20 | 1.16 | 2.20 | 38.5% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 1 | 16 | 1,107 | 4.32 | 13.61 | 27.28 | 39.3% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 1 | 64 | 1,126 | 4.40 | 54.52 | 101.99 | 39.9% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 2 | 1 | 719 | 2.81 | 1.37 | 2.01 | 57.5% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 2 | 16 | 1,438 | 5.62 | 10.97 | 20.89 | 65.8% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 2 | 64 | 1,404 | 5.48 | 42.56 | 107.83 | 64.0% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 4 | 1 | 683 | 2.67 | 1.44 | 2.72 | 66.1% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 4 | 16 | 1,580 | 6.17 | 9.80 | 18.84 | 89.5% | measured (2/2 runs) |
| Garage | PUT | 4KiB | 4 | 64 | 1,558 | 6.08 | 38.57 | 94.40 | 87.3% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 1 | 1 | 741 | 11.58 | 1.35 | 2.28 | 38.6% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 1 | 16 | 910 | 14.23 | 16.62 | 34.17 | 39.3% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 1 | 64 | 983 | 15.36 | 62.04 | 120.12 | 39.5% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 2 | 1 | 679 | 10.61 | 1.45 | 2.26 | 56.5% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 2 | 16 | 1,216 | 19.01 | 12.98 | 25.10 | 65.9% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 2 | 64 | 1,259 | 19.67 | 47.81 | 117.07 | 64.7% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 4 | 1 | 651 | 10.17 | 1.50 | 2.85 | 64.2% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 4 | 16 | 1,385 | 21.64 | 11.23 | 22.34 | 90.5% | measured (2/2 runs) |
| Garage | PUT | 16KiB | 4 | 64 | 1,446 | 22.59 | 40.29 | 109.00 | 87.7% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 1 | 1 | 474 | 29.64 | 2.09 | 3.42 | 38.6% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 1 | 16 | 605 | 37.79 | 25.03 | 50.34 | 39.3% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 1 | 64 | 636 | 39.76 | 91.83 | 191.33 | 39.9% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 2 | 1 | 474 | 29.65 | 2.05 | 3.17 | 55.4% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 2 | 16 | 787 | 49.16 | 20.22 | 35.95 | 69.6% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 2 | 64 | 816 | 51.01 | 73.50 | 176.74 | 68.2% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 4 | 1 | 488 | 30.51 | 1.98 | 3.74 | 66.4% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 4 | 16 | 939 | 58.68 | 16.56 | 30.70 | 97.1% | measured (2/2 runs) |
| Garage | PUT | 64KiB | 4 | 64 | 1,021 | 63.80 | 58.85 | 148.37 | 97.1% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 1 | 1 | 84.08 | 84.08 | 11.69 | 14.32 | 38.7% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 1 | 16 | 89.06 | 89.06 | 178.43 | 300.90 | 40.2% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 1 | 64 | 89.55 | 89.55 | 686.58 | 1219.58 | 42.7% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 2 | 1 | 94.72 | 94.72 | 10.52 | 12.87 | 51.1% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 2 | 16 | 126 | 126 | 125.58 | 199.40 | 78.1% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 2 | 64 | 124 | 124 | 491.92 | 1081.05 | 80.0% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 4 | 1 | 98.11 | 98.11 | 10.02 | 12.45 | 54.5% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 4 | 16 | 191 | 191 | 81.49 | 138.82 | 119.9% | measured (2/2 runs) |
| Garage | PUT | 1MiB | 4 | 64 | 192 | 192 | 281.47 | 770.19 | 124.1% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 1 | 1 | 5.81 | 92.93 | 169.58 | 195.06 | 49.0% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 1 | 16 | 6.03 | 96.49 | 2584.82 | 2937.33 | 63.1% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 1 | 64 | 5.86 | 93.82 | 10774.87 | 10913.62 | 77.3% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 2 | 1 | 7.22 | 116 | 136.01 | 154.36 | 80.5% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 2 | 16 | 8.17 | 131 | 1897.26 | 2427.33 | 109.3% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 2 | 64 | 7.96 | 127 | 7757.21 | 8034.50 | 141.9% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 4 | 1 | 9.03 | 144 | 109.16 | 130.10 | 96.5% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 4 | 16 | 13.45 | 215 | 1134.13 | 1503.45 | 175.0% | measured (2/2 runs) |
| Garage | PUT | 16MiB | 4 | 64 | 13.13 | 210 | 4657.85 | 4873.55 | 199.5% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 1 | 1 | 1.47 | 94.29 | 680.90 | 694.87 | 56.6% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 1 | 16 | 1.47 | 94.28 | 10846.77 | 10860.70 | 77.9% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 64MiB | 2 | 1 | 1.95 | 125 | 514.14 | 520.21 | 110.1% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 2 | 16 | 2.00 | 128 | 7992.41 | 8012.61 | 141.7% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 64MiB | 4 | 1 | 3.04 | 194 | 330.28 | 343.47 | 178.4% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 4 | 16 | 3.26 | 209 | 4866.18 | 4903.62 | 199.7% | measured (2/2 runs) |
| Garage | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 1 | 1 | 0.37 | 95.62 | 2691.66 | 2691.66 | 72.3% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 2 | 1 | 0.51 | 130 | 1972.21 | 1988.22 | 140.0% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 4 | 1 | 0.79 | 202 | 1278.57 | 1287.60 | 211.9% | measured (2/2 runs) |
| Garage | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 1GiB | 1 | 1 | 0.09 | 95.46 | 10727.65 | 10727.65 | 87.4% | measured (2/2 runs) |
| Garage | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 1GiB | 2 | 1 | 0.13 | 131 | 7861.42 | 7861.42 | 163.2% | measured (2/2 runs) |
| Garage | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 1GiB | 4 | 1 | 0.20 | 202 | 5090.22 | 5090.22 | 261.8% | measured (2/2 runs) |
| Garage | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 4KiB | 1 | 1 | 24.84 | 0.10 | 41.00 | 41.98 | 6.7% | measured (2/2 runs) |
| Garage | GET | 4KiB | 1 | 16 | 393 | 1.53 | 41.00 | 47.76 | 11.8% | measured (2/2 runs) |
| Garage | GET | 4KiB | 1 | 64 | 1,539 | 6.01 | 41.00 | 67.39 | 29.3% | measured (2/2 runs) |
| Garage | GET | 4KiB | 2 | 1 | 24.81 | 0.10 | 41.00 | 41.99 | 11.1% | measured (2/2 runs) |
| Garage | GET | 4KiB | 2 | 16 | 393 | 1.54 | 41.01 | 43.44 | 14.7% | measured (2/2 runs) |
| Garage | GET | 4KiB | 2 | 64 | 1,550 | 6.05 | 41.00 | 43.47 | 38.3% | measured (2/2 runs) |
| Garage | GET | 4KiB | 4 | 1 | 24.84 | 0.10 | 41.00 | 42.00 | 12.6% | measured (2/2 runs) |
| Garage | GET | 4KiB | 4 | 16 | 391 | 1.53 | 41.01 | 44.09 | 19.1% | measured (2/2 runs) |
| Garage | GET | 4KiB | 4 | 64 | 1,544 | 6.03 | 41.04 | 44.48 | 54.5% | measured (2/2 runs) |
| Garage | GET | 16KiB | 1 | 1 | 24.83 | 0.39 | 41.00 | 43.48 | 7.3% | measured (2/2 runs) |
| Garage | GET | 16KiB | 1 | 16 | 392 | 6.13 | 41.00 | 47.84 | 13.1% | measured (2/2 runs) |
| Garage | GET | 16KiB | 1 | 64 | 1,537 | 24.02 | 41.00 | 71.55 | 33.5% | measured (2/2 runs) |
| Garage | GET | 16KiB | 2 | 1 | 24.81 | 0.39 | 41.01 | 41.92 | 11.5% | measured (2/2 runs) |
| Garage | GET | 16KiB | 2 | 16 | 392 | 6.13 | 41.01 | 43.50 | 18.1% | measured (2/2 runs) |
| Garage | GET | 16KiB | 2 | 64 | 1,546 | 24.16 | 41.01 | 43.59 | 43.8% | measured (2/2 runs) |
| Garage | GET | 16KiB | 4 | 1 | 24.84 | 0.39 | 41.00 | 41.87 | 12.8% | measured (2/2 runs) |
| Garage | GET | 16KiB | 4 | 16 | 390 | 6.10 | 41.02 | 47.83 | 22.5% | measured (2/2 runs) |
| Garage | GET | 16KiB | 4 | 64 | 1,541 | 24.08 | 41.03 | 45.56 | 59.1% | measured (2/2 runs) |
| Garage | GET | 64KiB | 1 | 1 | 1,181 | 73.81 | 0.83 | 1.29 | 39.3% | measured (2/2 runs) |
| Garage | GET | 64KiB | 1 | 16 | 1,396 | 87.28 | 11.84 | 18.01 | 43.7% | measured (2/2 runs) |
| Garage | GET | 64KiB | 1 | 64 | 1,382 | 86.39 | 46.83 | 60.05 | 44.1% | measured (2/2 runs) |
| Garage | GET | 64KiB | 2 | 1 | 946 | 59.12 | 1.03 | 1.46 | 46.2% | measured (2/2 runs) |
| Garage | GET | 64KiB | 2 | 16 | 1,845 | 115 | 8.69 | 13.44 | 80.0% | measured (2/2 runs) |
| Garage | GET | 64KiB | 2 | 64 | 1,805 | 113 | 35.41 | 42.11 | 79.9% | measured (2/2 runs) |
| Garage | GET | 64KiB | 4 | 1 | 810 | 50.62 | 1.22 | 1.62 | 46.8% | measured (2/2 runs) |
| Garage | GET | 64KiB | 4 | 16 | 1,917 | 120 | 8.29 | 13.01 | 109.1% | measured (2/2 runs) |
| Garage | GET | 64KiB | 4 | 64 | 1,932 | 121 | 33.04 | 41.84 | 109.5% | measured (2/2 runs) |
| Garage | GET | 1MiB | 1 | 1 | 334 | 334 | 2.96 | 3.74 | 61.0% | measured (2/2 runs) |
| Garage | GET | 1MiB | 1 | 16 | 326 | 326 | 48.93 | 99.30 | 61.0% | measured (2/2 runs) |
| Garage | GET | 1MiB | 1 | 64 | 328 | 328 | 188.10 | 317.51 | 62.0% | measured (2/2 runs) |
| Garage | GET | 1MiB | 2 | 1 | 322 | 322 | 3.06 | 4.16 | 70.1% | measured (2/2 runs) |
| Garage | GET | 1MiB | 2 | 16 | 461 | 461 | 34.46 | 54.12 | 108.7% | measured (2/2 runs) |
| Garage | GET | 1MiB | 2 | 64 | 459 | 459 | 138.28 | 164.64 | 110.5% | measured (2/2 runs) |
| Garage | GET | 1MiB | 4 | 1 | 270 | 270 | 3.68 | 4.51 | 72.1% | measured (2/2 runs) |
| Garage | GET | 1MiB | 4 | 16 | 586 | 586 | 26.98 | 41.57 | 148.7% | measured (2/2 runs) |
| Garage | GET | 1MiB | 4 | 64 | 587 | 587 | 108.29 | 128.97 | 151.4% | measured (2/2 runs) |
| Garage | GET | 16MiB | 1 | 1 | 20.37 | 326 | 49.06 | 50.77 | 58.3% | measured (2/2 runs) |
| Garage | GET | 16MiB | 1 | 16 | 21.94 | 351 | 692.25 | 1080.03 | 66.0% | measured (2/2 runs) |
| Garage | GET | 16MiB | 1 | 64 | 22.01 | 352 | 2799.98 | 3263.09 | 82.9% | measured (2/2 runs) |
| Garage | GET | 16MiB | 2 | 1 | 19.38 | 310 | 51.64 | 56.16 | 71.2% | measured (2/2 runs) |
| Garage | GET | 16MiB | 2 | 16 | 29.67 | 475 | 531.07 | 630.41 | 119.7% | measured (2/2 runs) |
| Garage | GET | 16MiB | 2 | 64 | 30.85 | 494 | 2046.58 | 2121.42 | 154.3% | measured (2/2 runs) |
| Garage | GET | 16MiB | 4 | 1 | 21.50 | 344 | 46.40 | 50.51 | 88.3% | measured (2/2 runs) |
| Garage | GET | 16MiB | 4 | 16 | 39.33 | 629 | 402.40 | 459.22 | 174.2% | measured (2/2 runs) |
| Garage | GET | 16MiB | 4 | 64 | 39.57 | 633 | 1595.61 | 1651.88 | 224.3% | measured (2/2 runs) |
| Garage | GET | 64MiB | 1 | 1 | 4.88 | 312 | 204.79 | 216.12 | 69.1% | measured (2/2 runs) |
| Garage | GET | 64MiB | 1 | 16 | 5.52 | 353 | 2723.03 | 3658.97 | 84.6% | measured (2/2 runs) |
| Garage | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 64MiB | 2 | 1 | 5.02 | 321 | 199.33 | 213.54 | 91.6% | measured (2/2 runs) |
| Garage | GET | 64MiB | 2 | 16 | 7.38 | 472 | 2160.14 | 2315.43 | 154.6% | measured (2/2 runs) |
| Garage | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 64MiB | 4 | 1 | 5.66 | 362 | 176.67 | 199.32 | 116.6% | measured (2/2 runs) |
| Garage | GET | 64MiB | 4 | 16 | 9.89 | 633 | 1611.04 | 1716.67 | 232.6% | measured (2/2 runs) |
| Garage | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 1 | 1 | 1.28 | 328 | 779.20 | 803.49 | 78.8% | measured (2/2 runs) |
| Garage | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 2 | 1 | 1.26 | 322 | 794.77 | 815.10 | 109.9% | measured (2/2 runs) |
| Garage | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 4 | 1 | 1.36 | 348 | 731.92 | 773.27 | 147.2% | measured (2/2 runs) |
| Garage | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 1GiB | 1 | 1 | 0.37 | 383 | 2676.23 | 2678.55 | 91.9% | measured (2/2 runs) |
| Garage | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 1GiB | 2 | 1 | 0.37 | 377 | 2722.13 | 2731.47 | 140.2% | measured (2/2 runs) |
| Garage | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 1GiB | 4 | 1 | 0.37 | 375 | 2735.71 | 2754.76 | 189.3% | measured (2/2 runs) |
| Garage | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| Garage | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 4KiB | 1 | 1 | 1,040 | 4.06 | 0.91 | 2.02 | 34.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 1 | 16 | 1,439 | 5.62 | 10.87 | 21.15 | 39.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 1 | 64 | 1,722 | 6.73 | 35.52 | 69.02 | 39.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 2 | 1 | 849 | 3.32 | 1.15 | 1.96 | 43.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 2 | 16 | 2,298 | 8.98 | 6.73 | 14.60 | 77.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 2 | 64 | 2,550 | 9.96 | 24.42 | 48.22 | 77.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 4 | 1 | 768 | 3.00 | 1.28 | 1.81 | 50.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 4 | 16 | 3,187 | 12.45 | 4.67 | 11.41 | 113.9% | measured (2/2 runs) |
| SeaweedFS | PUT | 4KiB | 4 | 64 | 3,477 | 13.58 | 17.28 | 41.23 | 117.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 1 | 1 | 983 | 15.36 | 0.96 | 2.08 | 35.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 1 | 16 | 1,169 | 18.27 | 12.37 | 74.37 | 39.3% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 1 | 64 | 1,512 | 23.63 | 41.32 | 76.22 | 39.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 2 | 1 | 783 | 12.24 | 1.22 | 2.60 | 45.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 2 | 16 | 2,039 | 31.85 | 7.62 | 15.39 | 77.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 2 | 64 | 2,206 | 34.47 | 28.34 | 51.20 | 78.2% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 4 | 1 | 742 | 11.59 | 1.31 | 2.31 | 50.9% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 4 | 16 | 2,785 | 43.52 | 5.36 | 12.54 | 112.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 16KiB | 4 | 64 | 3,014 | 47.10 | 19.93 | 45.11 | 118.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 1 | 1 | 697 | 43.58 | 1.36 | 2.77 | 36.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 1 | 16 | 824 | 51.52 | 19.07 | 34.34 | 39.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 1 | 64 | 908 | 56.73 | 69.56 | 110.73 | 39.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 2 | 1 | 599 | 37.45 | 1.63 | 2.91 | 44.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 2 | 16 | 1,372 | 85.74 | 11.41 | 21.46 | 77.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 2 | 64 | 1,428 | 89.25 | 44.08 | 72.23 | 78.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 4 | 1 | 558 | 34.90 | 1.75 | 2.75 | 49.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 4 | 16 | 1,958 | 122 | 7.71 | 17.29 | 116.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64KiB | 4 | 64 | 2,073 | 130 | 29.37 | 63.60 | 120.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 1 | 1 | 104 | 104 | 9.53 | 12.01 | 37.9% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 1 | 16 | 105 | 105 | 151.40 | 204.86 | 39.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 1 | 64 | 104 | 104 | 475.69 | 1641.65 | 42.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 2 | 1 | 103 | 103 | 9.59 | 11.34 | 42.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 2 | 16 | 177 | 177 | 84.15 | 227.03 | 78.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 2 | 64 | 171 | 171 | 316.94 | 1111.73 | 81.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 4 | 1 | 89.71 | 89.71 | 9.92 | 13.02 | 40.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 4 | 16 | 293 | 293 | 49.92 | 136.65 | 129.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 1MiB | 4 | 64 | 274 | 274 | 189.50 | 675.07 | 131.0% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 1 | 1 | 6.40 | 102 | 156.67 | 206.64 | 49.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 1 | 16 | 5.70 | 91.25 | 3016.15 | 3156.53 | 57.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 1 | 64 | 5.81 | 92.97 | 10817.14 | 11011.05 | 77.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 2 | 1 | 9.84 | 157 | 98.65 | 139.05 | 83.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 2 | 16 | 10.34 | 165 | 1446.16 | 3222.66 | 106.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 2 | 64 | 9.86 | 158 | 6080.64 | 6487.92 | 133.3% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 4 | 1 | 10.58 | 169 | 92.49 | 121.92 | 94.6% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 4 | 16 | 17.96 | 287 | 842.39 | 1831.01 | 174.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 16MiB | 4 | 64 | 15.94 | 255 | 3859.17 | 4044.97 | 189.3% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 1 | 1 | 1.57 | 100 | 623.15 | 841.51 | 58.7% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 1 | 16 | 1.41 | 90.42 | 11322.22 | 11326.16 | 77.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 64MiB | 2 | 1 | 2.62 | 167 | 374.80 | 504.39 | 112.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 2 | 16 | 2.35 | 151 | 6742.88 | 6798.77 | 135.8% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 64MiB | 4 | 1 | 3.92 | 251 | 227.46 | 702.83 | 172.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 4 | 16 | 2.68 | 171 | 5330.86 | 5981.17 | 154.5% | measured (2/2 runs) |
| SeaweedFS | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 1 | 1 | 0.41 | 104 | 2673.21 | 2673.21 | 70.4% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 2 | 1 | 0.68 | 174 | 1450.97 | 1615.89 | 139.1% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 4 | 1 | 1.10 | 281 | 922.29 | 1027.06 | 219.5% | measured (2/2 runs) |
| SeaweedFS | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 1GiB | 1 | 1 | 0.10 | 104 | 9966.55 | 9966.55 | 84.3% | measured (2/2 runs) |
| SeaweedFS | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 1GiB | 2 | 1 | 0.17 | 171 | 6009.40 | 6009.40 | 164.3% | measured (2/2 runs) |
| SeaweedFS | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 1GiB | 4 | 1 | 0.28 | 289 | 3561.33 | 3561.33 | 273.9% | measured (2/2 runs) |
| SeaweedFS | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 4KiB | 1 | 1 | 2,048 | 8.00 | 0.47 | 0.79 | 32.7% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 1 | 16 | 3,183 | 12.43 | 4.92 | 9.26 | 41.2% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 1 | 64 | 3,570 | 13.94 | 17.30 | 37.25 | 40.5% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 2 | 1 | 1,684 | 6.58 | 0.58 | 0.77 | 41.9% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 2 | 16 | 5,048 | 19.72 | 3.04 | 7.15 | 79.2% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 2 | 64 | 5,484 | 21.42 | 11.17 | 26.77 | 78.9% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 4 | 1 | 1,502 | 5.87 | 0.65 | 0.84 | 49.6% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 4 | 16 | 6,313 | 24.66 | 2.32 | 6.67 | 105.3% | measured (2/2 runs) |
| SeaweedFS | GET | 4KiB | 4 | 64 | 7,108 | 27.76 | 8.32 | 23.25 | 108.9% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 1 | 1 | 1,936 | 30.26 | 0.49 | 0.87 | 33.4% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 1 | 16 | 3,012 | 47.07 | 5.04 | 16.94 | 41.4% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 1 | 64 | 3,500 | 54.68 | 17.70 | 39.27 | 41.1% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 2 | 1 | 1,631 | 25.49 | 0.60 | 0.85 | 42.1% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 2 | 16 | 4,756 | 74.31 | 3.19 | 7.78 | 80.8% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 2 | 64 | 5,224 | 81.62 | 11.80 | 26.85 | 79.7% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 4 | 1 | 1,478 | 23.09 | 0.67 | 0.82 | 50.3% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 4 | 16 | 5,997 | 93.70 | 2.44 | 7.02 | 106.6% | measured (2/2 runs) |
| SeaweedFS | GET | 16KiB | 4 | 64 | 6,707 | 105 | 8.70 | 24.99 | 110.0% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 1 | 1 | 1,682 | 105 | 0.56 | 1.33 | 34.5% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 1 | 16 | 2,462 | 154 | 6.25 | 14.58 | 42.6% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 1 | 64 | 2,667 | 167 | 22.80 | 50.68 | 42.6% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 2 | 1 | 1,448 | 90.53 | 0.67 | 1.11 | 44.4% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 2 | 16 | 3,995 | 250 | 3.78 | 9.43 | 81.6% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 2 | 64 | 4,144 | 259 | 14.67 | 34.79 | 81.6% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 4 | 1 | 1,359 | 84.96 | 0.72 | 0.93 | 53.1% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 4 | 16 | 5,158 | 322 | 2.82 | 8.42 | 109.6% | measured (2/2 runs) |
| SeaweedFS | GET | 64KiB | 4 | 64 | 5,631 | 352 | 10.43 | 28.67 | 113.4% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 1 | 1 | 652 | 652 | 1.50 | 2.43 | 54.7% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 1 | 16 | 719 | 719 | 21.97 | 37.33 | 58.8% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 1 | 64 | 725 | 725 | 85.92 | 138.38 | 59.0% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 2 | 1 | 648 | 648 | 1.52 | 1.95 | 65.1% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 2 | 16 | 1,128 | 1,128 | 13.77 | 27.07 | 104.3% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 2 | 64 | 1,148 | 1,148 | 54.82 | 91.78 | 106.0% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 4 | 1 | 651 | 651 | 1.52 | 1.81 | 72.2% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 4 | 16 | 1,587 | 1,587 | 9.46 | 22.51 | 138.8% | measured (2/2 runs) |
| SeaweedFS | GET | 1MiB | 4 | 64 | 1,589 | 1,589 | 38.18 | 86.02 | 140.1% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 1 | 1 | 52.26 | 836 | 18.99 | 24.05 | 55.9% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 1 | 16 | 63.17 | 1,011 | 245.36 | 374.79 | 64.0% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 1 | 64 | 65.14 | 1,042 | 892.36 | 1413.69 | 81.1% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 2 | 1 | 74.41 | 1,191 | 13.39 | 15.85 | 87.9% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 2 | 16 | 97.00 | 1,552 | 160.61 | 292.50 | 118.8% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 2 | 64 | 91.44 | 1,463 | 606.27 | 1817.02 | 145.9% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 4 | 1 | 82.34 | 1,318 | 12.10 | 14.75 | 103.4% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 4 | 16 | 128 | 2,054 | 122.39 | 204.83 | 159.1% | measured (2/2 runs) |
| SeaweedFS | GET | 16MiB | 4 | 64 | 122 | 1,955 | 477.82 | 1186.70 | 207.0% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 1 | 1 | 14.76 | 944 | 67.08 | 83.60 | 67.6% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 1 | 16 | 15.14 | 969 | 1007.46 | 1304.22 | 81.8% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 64MiB | 2 | 1 | 22.00 | 1,408 | 44.95 | 59.69 | 120.0% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 2 | 16 | 20.72 | 1,326 | 753.97 | 1006.65 | 152.1% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 64MiB | 4 | 1 | 24.89 | 1,593 | 39.92 | 57.56 | 141.4% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 4 | 16 | 29.64 | 1,897 | 527.47 | 802.89 | 217.4% | measured (2/2 runs) |
| SeaweedFS | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 1 | 1 | 3.62 | 926 | 280.04 | 291.35 | 75.3% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 2 | 1 | 5.75 | 1,473 | 172.61 | 195.66 | 145.6% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 4 | 1 | 6.58 | 1,685 | 151.61 | 173.68 | 170.1% | measured (2/2 runs) |
| SeaweedFS | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 1GiB | 1 | 1 | 0.99 | 1,011 | 1030.19 | 1073.17 | 90.5% | measured (2/2 runs) |
| SeaweedFS | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 1GiB | 2 | 1 | 1.40 | 1,433 | 725.84 | 751.12 | 167.9% | measured (2/2 runs) |
| SeaweedFS | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 1GiB | 4 | 1 | 1.74 | 1,784 | 579.75 | 592.21 | 220.0% | measured (2/2 runs) |
| SeaweedFS | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| SeaweedFS | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 4KiB | 1 | 1 | 1,287 | 5.03 | 0.73 | 1.55 | 15.2% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 1 | 16 | 2,317 | 9.05 | 6.70 | 12.71 | 23.2% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 1 | 64 | 2,208 | 8.63 | 28.24 | 38.95 | 23.6% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 2 | 1 | 1,328 | 5.19 | 0.70 | 1.50 | 16.3% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 2 | 16 | 4,379 | 17.10 | 3.37 | 17.12 | 36.7% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 2 | 64 | 4,046 | 15.81 | 14.49 | 34.25 | 35.7% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 4 | 1 | 1,311 | 5.12 | 0.72 | 1.62 | 16.5% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 4 | 16 | 5,585 | 21.82 | 2.62 | 6.56 | 46.5% | measured (2/2 runs) |
| HS5 | PUT | 4KiB | 4 | 64 | 5,386 | 21.04 | 11.12 | 21.84 | 45.4% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 1 | 1 | 1,134 | 17.71 | 0.82 | 1.98 | 15.0% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 1 | 16 | 1,853 | 28.96 | 8.27 | 18.61 | 23.1% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 1 | 64 | 1,820 | 28.44 | 34.09 | 45.85 | 23.3% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 2 | 1 | 1,228 | 19.19 | 0.76 | 2.15 | 17.1% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 2 | 16 | 3,808 | 59.50 | 3.94 | 17.24 | 39.2% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 2 | 64 | 3,708 | 57.94 | 16.19 | 33.65 | 39.2% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 4 | 1 | 1,209 | 18.89 | 0.78 | 1.95 | 17.5% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 4 | 16 | 4,777 | 74.64 | 3.03 | 7.05 | 49.8% | measured (2/2 runs) |
| HS5 | PUT | 16KiB | 4 | 64 | 4,750 | 74.21 | 12.85 | 22.47 | 49.7% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 1 | 1 | 879 | 54.96 | 1.07 | 2.31 | 17.3% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 1 | 16 | 1,527 | 95.42 | 10.23 | 13.65 | 28.5% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 1 | 64 | 1,536 | 95.97 | 41.26 | 48.17 | 29.0% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 2 | 1 | 997 | 62.33 | 0.94 | 1.90 | 19.6% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 2 | 16 | 3,129 | 196 | 4.94 | 9.02 | 51.4% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 2 | 64 | 3,043 | 190 | 20.56 | 27.28 | 51.5% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 4 | 1 | 998 | 62.34 | 0.95 | 2.31 | 20.4% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 4 | 16 | 3,710 | 232 | 4.00 | 8.26 | 62.4% | measured (2/2 runs) |
| HS5 | PUT | 64KiB | 4 | 64 | 3,782 | 236 | 16.63 | 22.17 | 63.6% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 1 | 1 | 233 | 233 | 4.21 | 5.57 | 30.2% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 1 | 16 | 299 | 299 | 52.05 | 81.21 | 38.1% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 1 | 64 | 293 | 293 | 209.82 | 343.44 | 39.2% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 2 | 1 | 330 | 330 | 2.94 | 4.57 | 45.3% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 2 | 16 | 429 | 429 | 35.89 | 67.67 | 61.0% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 2 | 64 | 424 | 424 | 141.59 | 258.02 | 65.3% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 4 | 1 | 319 | 319 | 3.05 | 5.09 | 45.3% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 4 | 16 | 435 | 435 | 36.59 | 73.96 | 64.3% | measured (2/2 runs) |
| HS5 | PUT | 1MiB | 4 | 64 | 431 | 431 | 146.98 | 272.06 | 67.3% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 1 | 1 | 19.33 | 309 | 51.52 | 55.74 | 45.2% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 1 | 16 | 19.58 | 313 | 784.48 | 1200.46 | 47.9% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 1 | 64 | 17.60 | 282 | 3817.23 | 4107.72 | 49.9% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 2 | 1 | 26.52 | 424 | 34.44 | 63.77 | 67.5% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 2 | 16 | 25.41 | 407 | 634.37 | 853.82 | 72.5% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 2 | 64 | 22.10 | 354 | 2872.32 | 3752.19 | 70.8% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 4 | 1 | 26.49 | 424 | 34.81 | 62.50 | 65.7% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 4 | 16 | 25.29 | 405 | 595.70 | 902.16 | 74.5% | measured (2/2 runs) |
| HS5 | PUT | 16MiB | 4 | 64 | 24.83 | 397 | 2378.17 | 4075.84 | 81.9% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 1 | 1 | 4.99 | 320 | 199.80 | 218.76 | 55.5% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 1 | 16 | 4.52 | 289 | 3484.76 | 4325.09 | 59.4% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 64MiB | 2 | 1 | 6.49 | 415 | 157.51 | 203.92 | 81.5% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 2 | 16 | 5.66 | 362 | 2797.31 | 3677.32 | 83.0% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 64MiB | 4 | 1 | 6.48 | 415 | 158.08 | 201.87 | 82.0% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 4 | 16 | 6.08 | 389 | 2531.81 | 3485.62 | 87.6% | measured (2/2 runs) |
| HS5 | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 1 | 1 | 1.28 | 328 | 784.08 | 794.54 | 65.4% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 2 | 1 | 1.58 | 405 | 647.94 | 662.30 | 94.1% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 4 | 1 | 1.59 | 406 | 647.70 | 661.37 | 94.6% | measured (2/2 runs) |
| HS5 | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 1GiB | 1 | 1 | 0.32 | 330 | 3099.51 | 3146.65 | 78.8% | measured (2/2 runs) |
| HS5 | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 1GiB | 2 | 1 | 0.39 | 400 | 2595.90 | 2604.92 | 110.8% | measured (2/2 runs) |
| HS5 | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 1GiB | 4 | 1 | 0.39 | 400 | 2600.30 | 2606.01 | 111.4% | measured (2/2 runs) |
| HS5 | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 4KiB | 1 | 1 | 4,093 | 15.99 | 0.23 | 0.42 | 19.1% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 1 | 16 | 12,412 | 48.49 | 1.22 | 3.54 | 37.3% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 1 | 64 | 12,305 | 48.07 | 5.08 | 13.67 | 37.4% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 2 | 1 | 4,175 | 16.31 | 0.23 | 0.36 | 18.7% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 2 | 16 | 15,372 | 60.05 | 0.85 | 4.25 | 53.0% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 2 | 64 | 15,803 | 61.73 | 3.55 | 17.10 | 53.1% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 4 | 1 | 3,799 | 14.84 | 0.25 | 0.33 | 20.4% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 4 | 16 | 14,713 | 57.47 | 0.91 | 3.86 | 57.8% | measured (2/2 runs) |
| HS5 | GET | 4KiB | 4 | 64 | 16,423 | 64.15 | 3.33 | 15.26 | 56.4% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 1 | 1 | 3,894 | 60.84 | 0.25 | 0.39 | 20.3% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 1 | 16 | 11,666 | 182 | 1.29 | 3.22 | 37.9% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 1 | 64 | 10,937 | 171 | 5.55 | 15.16 | 37.6% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 2 | 1 | 3,905 | 61.01 | 0.24 | 0.39 | 19.1% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 2 | 16 | 10,458 | 163 | 0.88 | 4.26 | 54.8% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 2 | 64 | 14,622 | 228 | 3.79 | 17.90 | 54.3% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 4 | 1 | 3,710 | 57.97 | 0.26 | 0.34 | 21.4% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 4 | 16 | 14,211 | 222 | 0.95 | 3.98 | 59.4% | measured (2/2 runs) |
| HS5 | GET | 16KiB | 4 | 64 | 16,002 | 250 | 3.44 | 14.78 | 58.6% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 1 | 1 | 3,512 | 219 | 0.28 | 0.46 | 20.9% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 1 | 16 | 9,497 | 594 | 1.59 | 3.67 | 38.7% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 1 | 64 | 8,959 | 560 | 6.98 | 16.91 | 38.8% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 2 | 1 | 3,642 | 228 | 0.26 | 0.39 | 21.5% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 2 | 16 | 12,415 | 776 | 1.08 | 4.86 | 58.5% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 2 | 64 | 12,759 | 797 | 4.36 | 19.06 | 59.5% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 4 | 1 | 3,326 | 208 | 0.29 | 0.37 | 23.3% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 4 | 16 | 12,073 | 755 | 1.15 | 4.32 | 61.6% | measured (2/2 runs) |
| HS5 | GET | 64KiB | 4 | 64 | 13,170 | 823 | 4.26 | 15.87 | 61.2% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 1 | 1 | 1,184 | 1,184 | 0.83 | 1.11 | 36.3% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 1 | 16 | 1,709 | 1,709 | 9.23 | 11.84 | 47.3% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 1 | 64 | 1,562 | 1,562 | 40.77 | 51.32 | 47.8% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 2 | 1 | 1,331 | 1,331 | 0.73 | 1.03 | 39.4% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 2 | 16 | 2,668 | 2,668 | 5.55 | 14.25 | 83.7% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 2 | 64 | 2,533 | 2,533 | 23.69 | 40.52 | 88.0% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 4 | 1 | 1,266 | 1,266 | 0.78 | 0.95 | 42.1% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 4 | 16 | 2,992 | 2,992 | 4.89 | 13.59 | 87.6% | measured (2/2 runs) |
| HS5 | GET | 1MiB | 4 | 64 | 2,823 | 2,823 | 20.94 | 58.09 | 89.4% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 1 | 1 | 90.39 | 1,446 | 11.04 | 12.94 | 47.9% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 1 | 16 | 100 | 1,604 | 156.27 | 243.70 | 53.5% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 1 | 64 | 93.49 | 1,496 | 630.50 | 1075.54 | 64.5% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 2 | 1 | 156 | 2,500 | 6.35 | 8.33 | 64.1% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 2 | 16 | 159 | 2,552 | 98.16 | 145.24 | 101.6% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 2 | 64 | 148 | 2,367 | 420.22 | 688.47 | 106.7% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 4 | 1 | 138 | 2,207 | 7.18 | 8.60 | 57.9% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 4 | 16 | 150 | 2,395 | 76.61 | 130.06 | 108.4% | measured (2/2 runs) |
| HS5 | GET | 16MiB | 4 | 64 | 193 | 3,081 | 317.87 | 596.13 | 110.9% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 1 | 1 | 27.79 | 1,778 | 35.75 | 41.64 | 57.5% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 1 | 16 | 26.29 | 1,682 | 568.86 | 912.43 | 66.8% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 64MiB | 2 | 1 | 40.74 | 2,608 | 24.43 | 27.83 | 78.5% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 2 | 16 | 37.66 | 2,410 | 414.12 | 647.56 | 116.4% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 64MiB | 4 | 1 | 36.21 | 2,318 | 27.62 | 31.46 | 68.5% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 4 | 16 | 51.12 | 3,272 | 313.26 | 480.96 | 126.4% | measured (2/2 runs) |
| HS5 | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 1 | 1 | 7.42 | 1,900 | 134.81 | 141.24 | 70.1% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 2 | 1 | 10.42 | 2,667 | 95.83 | 100.13 | 92.6% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 4 | 1 | 9.34 | 2,390 | 107.20 | 118.42 | 80.7% | measured (2/2 runs) |
| HS5 | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 1GiB | 1 | 1 | 1.82 | 1,860 | 553.96 | 570.84 | 84.7% | measured (2/2 runs) |
| HS5 | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 1GiB | 2 | 1 | 2.63 | 2,694 | 380.66 | 384.96 | 112.0% | measured (2/2 runs) |
| HS5 | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 1GiB | 4 | 1 | 2.36 | 2,416 | 426.49 | 438.24 | 100.0% | measured (2/2 runs) |
| HS5 | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| HS5 | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 4KiB | 1 | 1 | 1,505 | 5.88 | 0.61 | 1.47 | 24.0% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 1 | 16 | 2,815 | 11.00 | 5.66 | 9.51 | 38.6% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 1 | 64 | 2,757 | 10.77 | 22.12 | 28.01 | 39.0% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 2 | 1 | 1,577 | 6.16 | 0.58 | 1.40 | 26.1% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 2 | 16 | 4,777 | 18.66 | 2.99 | 7.46 | 63.2% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 2 | 64 | 4,409 | 17.22 | 11.29 | 200.87 | 60.3% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 4 | 1 | 1,475 | 5.76 | 0.63 | 1.55 | 27.0% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 4 | 16 | 4,629 | 18.08 | 3.06 | 9.53 | 70.0% | measured (2/2 runs) |
| VersityGW | PUT | 4KiB | 4 | 64 | 4,263 | 16.65 | 11.40 | 165.28 | 65.5% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 1 | 1 | 1,396 | 21.81 | 0.66 | 1.58 | 24.3% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 1 | 16 | 2,212 | 34.56 | 6.86 | 10.97 | 36.7% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 1 | 64 | 2,346 | 36.66 | 25.40 | 39.71 | 38.8% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 2 | 1 | 1,334 | 20.85 | 0.65 | 1.56 | 25.6% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 2 | 16 | 3,846 | 60.10 | 3.49 | 8.63 | 60.9% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 2 | 64 | 4,455 | 69.62 | 13.03 | 70.97 | 71.6% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 4 | 1 | 1,240 | 19.38 | 0.69 | 1.72 | 25.6% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 4 | 16 | 3,699 | 57.80 | 3.52 | 10.65 | 66.4% | measured (2/2 runs) |
| VersityGW | PUT | 16KiB | 4 | 64 | 4,213 | 65.82 | 13.38 | 39.18 | 74.8% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 1 | 1 | 1,045 | 65.30 | 0.89 | 1.96 | 25.0% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 1 | 16 | 1,673 | 105 | 9.74 | 14.12 | 38.8% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 1 | 64 | 1,673 | 105 | 28.38 | 508.43 | 38.5% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 2 | 1 | 1,021 | 63.81 | 0.89 | 1.96 | 27.2% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 2 | 16 | 3,011 | 188 | 5.06 | 10.14 | 70.6% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 2 | 64 | 3,108 | 194 | 19.67 | 81.61 | 75.0% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 4 | 1 | 983 | 61.44 | 0.94 | 2.04 | 28.3% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 4 | 16 | 3,023 | 189 | 4.71 | 14.41 | 77.1% | measured (2/2 runs) |
| VersityGW | PUT | 64KiB | 4 | 64 | 3,242 | 203 | 17.70 | 58.49 | 82.7% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 1 | 1 | 222 | 222 | 4.36 | 6.88 | 35.4% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 1 | 16 | 247 | 247 | 63.86 | 163.18 | 39.9% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 1 | 64 | 240 | 240 | 122.58 | 2302.66 | 41.0% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 2 | 1 | 230 | 230 | 4.28 | 5.64 | 38.2% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 2 | 16 | 405 | 405 | 39.19 | 133.85 | 74.2% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 2 | 64 | 425 | 425 | 149.32 | 205.18 | 80.1% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 4 | 1 | 226 | 226 | 4.36 | 5.84 | 38.9% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 4 | 16 | 542 | 542 | 28.41 | 67.92 | 100.0% | measured (2/2 runs) |
| VersityGW | PUT | 1MiB | 4 | 64 | 528 | 528 | 110.79 | 254.75 | 101.0% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 1 | 1 | 16.89 | 270 | 59.38 | 64.78 | 49.0% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 1 | 16 | 16.95 | 271 | 894.94 | 1374.03 | 53.9% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 1 | 64 | 17.09 | 273 | 3474.45 | 4244.77 | 59.2% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 2 | 1 | 17.81 | 285 | 55.96 | 59.60 | 50.0% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 2 | 16 | 24.33 | 389 | 595.38 | 1229.94 | 90.6% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 2 | 64 | 27.35 | 438 | 1994.66 | 3544.93 | 115.2% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 4 | 1 | 17.32 | 277 | 57.53 | 63.47 | 49.8% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 4 | 16 | 33.18 | 531 | 440.47 | 921.60 | 118.8% | measured (2/2 runs) |
| VersityGW | PUT | 16MiB | 4 | 64 | 37.88 | 606 | 1627.91 | 2374.74 | 146.9% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 1 | 1 | 3.70 | 237 | 270.41 | 280.07 | 56.1% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 1 | 16 | 2.96 | 190 | 4580.76 | 5421.93 | 49.5% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 64MiB | 2 | 1 | 5.59 | 358 | 178.41 | 195.35 | 96.7% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 2 | 16 | 5.94 | 380 | 2573.50 | 2972.25 | 120.5% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 64MiB | 4 | 1 | 7.29 | 466 | 136.02 | 168.71 | 127.4% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 4 | 16 | 8.47 | 542 | 1863.61 | 2260.79 | 172.4% | measured (2/2 runs) |
| VersityGW | PUT | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 1 | 1 | 0.95 | 243 | 1054.03 | 1083.36 | 66.5% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 2 | 1 | 1.46 | 375 | 682.97 | 702.28 | 118.7% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 4 | 1 | 1.92 | 492 | 517.69 | 560.03 | 154.2% | measured (2/2 runs) |
| VersityGW | PUT | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 1GiB | 1 | 1 | 0.18 | 180 | 6039.34 | 6039.34 | 61.9% | measured (2/2 runs) |
| VersityGW | PUT | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 1GiB | 2 | 1 | 0.22 | 224 | 4946.60 | 4946.60 | 87.5% | measured (2/2 runs) |
| VersityGW | PUT | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 1GiB | 4 | 1 | 0.23 | 237 | 4864.75 | 4864.75 | 95.7% | measured (2/2 runs) |
| VersityGW | PUT | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | PUT | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 4KiB | 1 | 1 | 2,138 | 8.35 | 0.43 | 1.01 | 22.7% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 1 | 16 | 4,921 | 19.22 | 3.01 | 6.86 | 39.4% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 1 | 64 | 5,166 | 20.18 | 11.96 | 20.20 | 38.9% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 2 | 1 | 2,263 | 8.84 | 0.41 | 1.04 | 25.0% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 2 | 16 | 6,626 | 25.88 | 2.12 | 6.14 | 54.4% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 2 | 64 | 6,793 | 26.54 | 8.22 | 20.75 | 56.8% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 4 | 1 | 2,097 | 8.19 | 0.45 | 1.20 | 26.5% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 4 | 16 | 6,617 | 25.85 | 2.08 | 7.29 | 63.5% | measured (2/2 runs) |
| VersityGW | GET | 4KiB | 4 | 64 | 7,033 | 27.47 | 8.05 | 22.04 | 67.0% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 1 | 1 | 2,085 | 32.58 | 0.45 | 1.04 | 23.8% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 1 | 16 | 4,753 | 74.26 | 3.11 | 7.14 | 39.6% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 1 | 64 | 4,724 | 73.82 | 13.05 | 21.18 | 40.1% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 2 | 1 | 2,231 | 34.86 | 0.41 | 1.09 | 25.5% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 2 | 16 | 6,404 | 100 | 2.19 | 6.30 | 54.6% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 2 | 64 | 6,556 | 102 | 8.68 | 21.13 | 57.6% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 4 | 1 | 2,075 | 32.43 | 0.45 | 1.20 | 27.7% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 4 | 16 | 6,380 | 99.69 | 2.16 | 7.33 | 64.5% | measured (2/2 runs) |
| VersityGW | GET | 16KiB | 4 | 64 | 6,771 | 106 | 8.48 | 23.75 | 67.3% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 1 | 1 | 2,012 | 126 | 0.46 | 1.07 | 23.2% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 1 | 16 | 4,747 | 297 | 3.09 | 7.33 | 39.8% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 1 | 64 | 4,670 | 292 | 12.63 | 53.40 | 40.5% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 2 | 1 | 1,456 | 91.01 | 0.45 | 1.10 | 25.2% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 2 | 16 | 5,900 | 369 | 2.41 | 6.59 | 53.9% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 2 | 64 | 6,039 | 377 | 9.45 | 22.87 | 56.3% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 4 | 1 | 1,994 | 125 | 0.47 | 1.27 | 27.7% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 4 | 16 | 5,975 | 373 | 2.32 | 7.82 | 63.3% | measured (2/2 runs) |
| VersityGW | GET | 64KiB | 4 | 64 | 6,343 | 396 | 9.10 | 25.07 | 66.8% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 1 | 1 | 880 | 880 | 1.10 | 1.94 | 26.6% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 1 | 16 | 2,865 | 2,865 | 5.15 | 13.23 | 45.2% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 1 | 64 | 2,995 | 2,995 | 19.43 | 58.46 | 47.4% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 2 | 1 | 960 | 960 | 1.01 | 2.05 | 27.7% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 2 | 16 | 2,097 | 2,097 | 7.29 | 15.93 | 42.2% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 2 | 64 | 2,093 | 2,093 | 30.51 | 62.78 | 44.1% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 4 | 1 | 873 | 873 | 1.12 | 2.04 | 28.7% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 4 | 16 | 2,883 | 2,883 | 5.11 | 13.66 | 55.7% | measured (2/2 runs) |
| VersityGW | GET | 1MiB | 4 | 64 | 2,984 | 2,984 | 19.74 | 52.89 | 57.8% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 1 | 1 | 93.36 | 1,494 | 10.69 | 12.82 | 15.1% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 1 | 16 | 317 | 5,067 | 46.79 | 113.04 | 36.2% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 1 | 64 | 310 | 4,958 | 188.76 | 416.97 | 53.5% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 2 | 1 | 115 | 1,843 | 8.47 | 14.22 | 15.2% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 2 | 16 | 202 | 3,237 | 76.10 | 148.57 | 29.8% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 2 | 64 | 201 | 3,209 | 289.22 | 579.42 | 62.9% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 4 | 1 | 93.33 | 1,493 | 10.72 | 12.53 | 14.2% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 4 | 16 | 344 | 5,506 | 45.02 | 89.76 | 38.5% | measured (2/2 runs) |
| VersityGW | GET | 16MiB | 4 | 64 | 341 | 5,457 | 179.92 | 343.45 | 76.9% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 1 | 1 | 25.73 | 1,647 | 39.05 | 45.40 | 21.4% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 1 | 16 | 79.15 | 5,065 | 183.73 | 469.44 | 49.8% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 64MiB | 2 | 1 | 25.05 | 1,603 | 31.03 | 108.12 | 24.1% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 2 | 16 | 50.46 | 3,230 | 300.43 | 576.10 | 61.0% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 64MiB | 4 | 1 | 19.56 | 1,252 | 39.97 | 89.24 | 23.8% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 4 | 16 | 89.19 | 5,708 | 175.70 | 276.49 | 73.8% | measured (2/2 runs) |
| VersityGW | GET | 64MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 1 | 1 | 6.90 | 1,766 | 143.82 | 158.18 | 27.6% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 2 | 1 | 8.52 | 2,180 | 116.38 | 143.07 | 32.7% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 4 | 1 | 6.69 | 1,713 | 149.69 | 168.32 | 32.6% | measured (2/2 runs) |
| VersityGW | GET | 256MiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 256MiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 1GiB | 1 | 1 | 1.78 | 1,819 | 562.37 | 612.36 | 37.4% | measured (2/2 runs) |
| VersityGW | GET | 1GiB | 1 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 1GiB | 1 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 1GiB | 2 | 1 | 2.16 | 2,208 | 461.46 | 512.69 | 46.3% | measured (2/2 runs) |
| VersityGW | GET | 1GiB | 2 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 1GiB | 2 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 1GiB | 4 | 1 | 1.42 | 1,451 | 577.22 | 1820.41 | 46.1% | measured (2/2 runs) |
| VersityGW | GET | 1GiB | 4 | 16 | - | - | - | - | - | not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB) |
| VersityGW | GET | 1GiB | 4 | 64 | - | - | - | - | - | not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB) |

## Unmeasured Cells

- AwanFS PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- AwanFS GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- MinIO GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- RustFS GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- Garage GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- SeaweedFS GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- HS5 GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW PUT 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 64MiB cores=1 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 64MiB cores=2 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 64MiB cores=4 c=64: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=1 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=1 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=2 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=2 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=4 c=16: not measured: estimated in-flight working set (4096 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 256MiB cores=4 c=64: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 1GiB cores=1 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 1GiB cores=1 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 1GiB cores=2 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 1GiB cores=2 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 1GiB cores=4 c=16: not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)
- VersityGW GET 1GiB cores=4 c=64: not measured: estimated in-flight working set (65536 MiB) exceeds safe RAM budget (2048 MiB)
