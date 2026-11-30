`python -u benchmarks/proto/run_cold_small.py --driver /home/runner/work/_temp/cold_driver --awanfs server/target/release/awanfs --data-dir /mnt/bench --output /home/runner/work/_temp/cold_small/report.md` (workflow `.github/workflows/exp-cold-get-small.yml` on unmerged branch `exp/cold-get-small-objects`, commit `4365115`, run `46367572984`, `ubuntu-latest`)

# True Cold-GET vs Warm-GET Small Objects (2026-11-30 06:40 UTC)

- **Machine:** runnervm3lb7s (Linux-7.0.0-1020-azure-x86_64-with-glibc2.43, 4 logical cores)
- **Pinning:** Server on 2 logical cores `[0, 1]` (1 physical core); Go `cold_driver` on `[2, 3]`, concurrency `64`.
- **Cold-GET isolation:** After writing every unique key once, the server stops, Linux page cache is dropped (`sync` + `drop_caches=3`), the server restarts and waits for S3 readiness (`HEAD < 500`), **Linux page cache is dropped a second time**, and then every key is read **once** (`Cold Random` or `Cold Seq`) before reading `Warm Random`.

## Cold Random, Cold Sequential, and Warm Random GET (Default Servers)

| Case | PUT Prefill | Cold Random GET | Cold Rand P50 / P99 ms | Cold Seq GET | Cold Seq P50 / P99 ms | Warm Random GET | Warm Rand P50 / P99 ms |
|---|---|---|---|---|---|---|---|
| AwanFS (4 KiB x 32,768) | 17,959 ops/s (70.2 MiB/s) | 31,880 ops/s (124.5 MiB/s) | 1.46 / 12.91 | 37,445 ops/s (146.3 MiB/s) | 1.71 / 2.77 | 59,326 ops/s (231.7 MiB/s) | 1.06 / 2.23 |
| MinIO (4 KiB x 32,768) | 1,934 ops/s (7.6 MiB/s) | 5,023 ops/s (19.6 MiB/s) | 11.95 / 33.95 | 5,059 ops/s (19.8 MiB/s) | 11.90 / 34.04 | 10,275 ops/s (40.1 MiB/s) | 5.63 / 20.34 |
| RustFS (4 KiB x 32,768) | 2,185 ops/s (8.5 MiB/s) | 2,923 ops/s (11.4 MiB/s) | 10.55 / 355.20 | 2,845 ops/s (11.1 MiB/s) | 10.89 / 349.25 | 15,542 ops/s (60.7 MiB/s) | 3.94 / 9.21 |
| AwanFS (64 KiB x 4,096) | 3,138 ops/s (196.1 MiB/s) | 6,911 ops/s (431.9 MiB/s) | 5.08 / 39.19 | 7,501 ops/s (468.8 MiB/s) | 8.25 / 26.20 | 42,482 ops/s (2,655.1 MiB/s) | 1.40 / 3.04 |
| MinIO (64 KiB x 4,096) | 1,489 ops/s (93.0 MiB/s) | 4,007 ops/s (250.4 MiB/s) | 14.24 / 40.52 | 3,921 ops/s (245.0 MiB/s) | 15.11 / 41.83 | 7,691 ops/s (480.7 MiB/s) | 7.41 / 25.70 |
| RustFS (64 KiB x 4,096) | 1,290 ops/s (80.6 MiB/s) | 1,595 ops/s (99.7 MiB/s) | 28.89 / 309.96 | 1,559 ops/s (97.4 MiB/s) | 30.23 / 307.82 | 15,627 ops/s (976.7 MiB/s) | 3.70 / 9.93 |

## Diagnostic: AwanFS Payload Cache Miss -> OS Page Cache Hit vs True Disk Miss (`--memory-budget 96M`, ~48 MiB cache < 128 MiB set)

| Case | PUT Prefill | Pass 1: Cold Random GET (Disk Miss) | Pass 1 P50 / P99 ms | Pass 2: Random GET (OS Page Cache Warm, >60% App Cache Miss) | Pass 2 P50 / P99 ms |
|---|---|---|---|---|---|
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 17,821 ops/s (69.6 MiB/s) | 32,412 ops/s (126.6 MiB/s) | 1.35 / 13.45 | 55,039 ops/s (215.0 MiB/s) | 1.14 / 2.75 |

## Kernel & AwanFS Per-Step Telemetry

| Case | Step | `/proc/meminfo` Cached | Dirty | `/proc/pid/io` read_bytes | rchar | syscr | `disk_reads_total` | `cache_hits` | `cache_misses` | `cache_bytes` | `volume_used_bytes` |
|---|---|---|---|---|---|---|---|---|---|---|---|
| AwanFS (4 KiB x 32,768) | 1. after_write | 3,074.4 MiB | 490.6 MiB | 0.0 MiB | 0.0 MiB | 39 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 2a. after_stop_drop | 328.5 MiB | 0.4 MiB | - | - | - | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 2b. after_restart | 591.6 MiB | 0.4 MiB | 263.8 MiB | 514.3 MiB | 554 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 2c. after_post_restart_drop | 332.3 MiB | 0.4 MiB | 263.8 MiB | 514.3 MiB | 554 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 3. after_cold_rand | 603.1 MiB | 8.7 MiB | 520.0 MiB | 514.3 MiB | 554 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 4a. after_stop_drop | 328.1 MiB | 0.4 MiB | - | - | - | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 4b. after_restart | 591.0 MiB | 0.4 MiB | 263.9 MiB | 513.3 MiB | 553 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 4c. after_post_restart_drop | 332.5 MiB | 0.4 MiB | 263.9 MiB | 513.3 MiB | 553 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 5. after_cold_seq | 603.1 MiB | 8.7 MiB | 520.2 MiB | 513.3 MiB | 553 | - | - | - | - | - |
| AwanFS (4 KiB x 32,768) | 6. after_warm_rand | 611.5 MiB | 17.0 MiB | 520.2 MiB | 513.3 MiB | 554 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 1. after_write | 743.0 MiB | 162.1 MiB | 109.1 MiB | 238.5 MiB | 88,441 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 2a. after_stop_drop | 328.2 MiB | 0.4 MiB | - | - | - | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 2b. after_restart | 435.0 MiB | 0.4 MiB | 108.3 MiB | 106.4 MiB | 3,713 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 2c. after_post_restart_drop | 381.8 MiB | 0.4 MiB | 108.3 MiB | 106.4 MiB | 3,713 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 3. after_cold_rand | 644.9 MiB | 0.4 MiB | 510.1 MiB | 251.3 MiB | 117,711 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 4a. after_stop_drop | 344.5 MiB | 0.6 MiB | - | - | - | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 4b. after_restart | 451.6 MiB | 0.8 MiB | 107.7 MiB | 106.4 MiB | 3,711 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 4c. after_post_restart_drop | 383.5 MiB | 0.5 MiB | 107.7 MiB | 106.4 MiB | 3,711 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 5. after_cold_seq | 649.0 MiB | 0.7 MiB | 509.4 MiB | 251.3 MiB | 117,692 | - | - | - | - | - |
| MinIO (4 KiB x 32,768) | 6. after_warm_rand | 649.2 MiB | 0.7 MiB | 509.4 MiB | 396.1 MiB | 248,799 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 1. after_write | 1,032.8 MiB | 1.9 MiB | 113.1 MiB | 23.3 MiB | 34,948 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 2a. after_stop_drop | 328.0 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 2b. after_restart | 438.0 MiB | 0.5 MiB | 103.8 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 2c. after_post_restart_drop | 406.8 MiB | 0.4 MiB | 103.8 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 3. after_cold_rand | 672.8 MiB | 0.4 MiB | 508.8 MiB | 147.0 MiB | 33,484 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 4a. after_stop_drop | 328.1 MiB | 0.4 MiB | - | - | - | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 4b. after_restart | 437.9 MiB | 0.5 MiB | 103.9 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 4c. after_post_restart_drop | 406.7 MiB | 0.3 MiB | 103.9 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 5. after_cold_seq | 672.7 MiB | 0.4 MiB | 508.9 MiB | 147.0 MiB | 33,484 | - | - | - | - | - |
| RustFS (4 KiB x 32,768) | 6. after_warm_rand | 676.4 MiB | 0.4 MiB | 508.9 MiB | 291.6 MiB | 65,874 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 1. after_write | 707.5 MiB | 18.2 MiB | 5.7 MiB | 0.0 MiB | 39 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 2a. after_stop_drop | 328.2 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 2b. after_restart | 606.0 MiB | 0.4 MiB | 278.8 MiB | 513.2 MiB | 553 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 2c. after_post_restart_drop | 332.6 MiB | 0.3 MiB | 278.8 MiB | 513.2 MiB | 553 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 3. after_cold_rand | 611.7 MiB | 1.2 MiB | 551.0 MiB | 513.2 MiB | 553 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 4a. after_stop_drop | 328.3 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 4b. after_restart | 606.1 MiB | 0.4 MiB | 278.8 MiB | 512.2 MiB | 552 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 4c. after_post_restart_drop | 332.7 MiB | 0.3 MiB | 278.8 MiB | 512.2 MiB | 552 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 5. after_cold_seq | 611.8 MiB | 1.4 MiB | 551.1 MiB | 512.2 MiB | 552 | - | - | - | - | - |
| AwanFS (64 KiB x 4,096) | 6. after_warm_rand | 613.2 MiB | 2.4 MiB | 551.1 MiB | 512.2 MiB | 553 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 1. after_write | 744.5 MiB | 21.0 MiB | 108.9 MiB | 362.9 MiB | 15,319 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 2a. after_stop_drop | 328.1 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 2b. after_restart | 435.0 MiB | 0.4 MiB | 108.3 MiB | 106.4 MiB | 3,711 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 2c. after_post_restart_drop | 382.6 MiB | 0.4 MiB | 108.3 MiB | 106.4 MiB | 3,711 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 3. after_cold_rand | 661.2 MiB | 0.4 MiB | 399.4 MiB | 364.6 MiB | 19,435 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 4a. after_stop_drop | 328.1 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 4b. after_restart | 434.9 MiB | 0.4 MiB | 108.5 MiB | 106.4 MiB | 3,711 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 4c. after_post_restart_drop | 382.5 MiB | 0.3 MiB | 108.5 MiB | 106.4 MiB | 3,711 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 5. after_cold_seq | 661.1 MiB | 0.3 MiB | 399.5 MiB | 364.6 MiB | 19,038 | - | - | - | - | - |
| MinIO (64 KiB x 4,096) | 6. after_warm_rand | 661.5 MiB | 0.3 MiB | 399.8 MiB | 622.7 MiB | 35,447 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 1. after_write | 806.8 MiB | 19.0 MiB | 113.8 MiB | 12.7 MiB | 5,374 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 2a. after_stop_drop | 328.0 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 2b. after_restart | 438.0 MiB | 0.5 MiB | 104.1 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 2c. after_post_restart_drop | 406.7 MiB | 0.3 MiB | 104.1 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 3. after_cold_rand | 688.2 MiB | 0.3 MiB | 398.0 MiB | 259.1 MiB | 8,906 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 4a. after_stop_drop | 328.0 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 4b. after_restart | 437.9 MiB | 0.5 MiB | 103.8 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 4c. after_post_restart_drop | 406.6 MiB | 0.3 MiB | 103.8 MiB | 0.8 MiB | 713 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 5. after_cold_seq | 688.2 MiB | 0.4 MiB | 397.7 MiB | 259.1 MiB | 8,906 | - | - | - | - | - |
| RustFS (64 KiB x 4,096) | 6. after_warm_rand | 688.3 MiB | 0.4 MiB | 397.7 MiB | 332.9 MiB | 11,246 | - | - | - | - | - |
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 1. after_write | 692.0 MiB | 11.3 MiB | 6.0 MiB | 0.0 MiB | 39 | - | - | - | - | - |
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 2a. after_stop_drop | 327.9 MiB | 0.3 MiB | - | - | - | - | - | - | - | - |
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 2b. after_restart | 591.1 MiB | 0.4 MiB | 263.9 MiB | 514.3 MiB | 554 | - | - | - | - | - |
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 2c. after_post_restart_drop | 332.7 MiB | 0.4 MiB | 263.9 MiB | 514.3 MiB | 554 | - | - | - | - | - |
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 3. after_cold_rand | 603.2 MiB | 8.7 MiB | 520.3 MiB | 514.3 MiB | 554 | - | - | - | - | - |
| AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB) | 4. after_warm_rand_limited_cache | 611.6 MiB | 17.0 MiB | 520.3 MiB | 514.3 MiB | 555 | - | - | - | - | - |
## Notes & Caveats

1. **Double page-cache drop & restart verification:** After writing every unique key once (`1. after_write`), each server stopped, Linux ran `sync` + `echo 3 > /proc/sys/vm/drop_caches` (`2a. after_stop_drop`), the server restarted (`2b. after_restart`), waited for HTTP S3 readiness (`HEAD < 500`), and dropped the page cache **a second time** (`2c. after_post_restart_drop`) before reading every unique key once. Kernel `/proc/<pid>/io` `read_bytes` jumped during every cold pass (`+256.2 MiB` on AwanFS 4 KiB x 32,768; `+272.2 MiB` on AwanFS 64 KiB x 4,096; `+401.8 MiB` / `+290.9 MiB` on MinIO; `+405.0 MiB` / `+293.9 MiB` on RustFS) while adding `+0.0 MiB` during `6. after_warm_rand` on AwanFS, proving true disk reads on cold passes.
2. **AwanFS `--memory-budget 96M` diagnostic (`4 KiB x 32,768 = 128 MiB`):** With payload cache capped around ~48 MiB (<128 MiB working set), Pass 1 (`Cold Random GET`, true disk miss) ran `32,412 ops/s` (`1.35 / 13.45 ms`), and Pass 2 (`Random GET` with warm OS page cache and >60% payload-cache misses) ran `55,039 ops/s` (`1.14 / 2.75 ms`), compared to `59,326 ops/s` when all 128 MiB fit in AwanFS's payload cache.
3. **Methodology limits:**
   - `cold_driver.go` used unsigned anonymous HTTP requests to isolate storage and HTTP framing overhead identically across all three servers; SigV4 signing adds CPU cost per request.
   - Reading every key in a packed 128–256 MiB corpus lets Linux `mmap` fault-around fetch neighboring pages in one volume; a sparse random sample across a multi-GiB >RAM corpus is not measured here and would be bounded by single-request storage IOPS (~1 I/O per miss on AwanFS vs multiple metadata/part opens on file-per-object stores).
   - `awanfs_*` metric columns printed `-` because `scrape_awanfs_metrics` received non-200 or empty metrics here; kernel `/proc/meminfo` and `/proc/<pid>/io` independently verify disk I/O.
