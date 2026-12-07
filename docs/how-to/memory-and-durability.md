# Choose Durability, Compaction, Scrub, and Memory Budget

Select the right `--durability` mode for your workload, understand boot CRC checks, configure background compaction and scrubbing, and size `--memory-budget` to avoid `503 SlowDown` errors or allocator retention.

## 1. Choose a `--durability` Mode

`--durability` (`AWANFS_DURABILITY`) controls when a write (`PUT`, `DELETE`, `CompleteMultipartUpload`) is acknowledged relative to disk sync:

| Mode | Power-cut guarantee | Process-kill (`SIGKILL`) guarantee | Relative write latency | Best for |
|---|---|---|---|---|
| `group` (default) | Zero loss of acknowledged writes; concurrent writers share a single volume+journal sync | Zero loss of acknowledged writes | Fast under concurrency (batched sync) | General S3 workloads and production |
| `strict` | Zero loss of acknowledged writes; every write syncs on its own before responding | Zero loss of acknowledged writes | Highest latency (no sync batching) | Single-writer workloads requiring isolated per-request fsync |
| `fast` | Up to ~1 s of acknowledged writes can be lost (background thread syncs once per second) | Writes behind a gap survive only once the next 1 s sync writes journal records (`#412`) | Lowest latency | Scratch data, caches, or data you can re-fetch |

A clean stop (`Ctrl-C`, `SIGTERM`, or Windows SCM `Stop`) always syncs every volume before exiting regardless of mode. Note that `--profile production` refuses `--durability fast`.

## 2. Startup Verification (`--verify-payloads-at-boot`)

By default, startup reads each volume's needle headers and verifies payload CRCs only for needles not yet recorded in the journal (`#412`). Pass `--verify-payloads-at-boot` (`AWANFS_VERIFY_PAYLOADS_AT_BOOT=1`) when you want startup to read and verify the CRC of every stored payload byte (for example, after storage hardware errors or when upgrading without a clean stop from a build prior to `#412`).

## 3. Configure Compaction and Background Scrub

### Auto-compaction and `--reclaim-within`

- `--auto-compaction on|off` (`AWANFS_AUTO_COMPACTION`, default `on`) checks volumes every 10 minutes and compacts any volume with at least 20% dead bytes (minimum 1 GiB unless `--reclaim-within` applies).
- On Linux filesystems supporting reflinks (XFS, Btrfs), live needles are cloned via `ioctl(FICLONERANGE)` without copying payload bytes. On ext4, tmpfs, Windows NTFS, or per-call reflink errors, compaction falls back automatically to sector-aligned read+write throttled to `--compaction-rate <MB/s>` (`AWANFS_COMPACTION_RATE_MB`, default `50`, `0` = unlimited).
- `--reclaim-within <DUR>` (`AWANFS_RECLAIM_WITHIN`, e.g. `30d`, `12h`, `15m`, `90s`) ensures deleted and overwritten bytes are removed from volume files within `<DUR>` plus one pass; compaction runs every tenth of `<DUR>` (`1 s..10 min`), even if `--auto-compaction` is `off`, and dead bytes found at startup count as due.

### Background scrub

`--scrub-mib-per-sec <n>` (`AWANFS_SCRUB_MIB_PER_SEC`, default `10`) caps the background needle verification read rate across stored volumes every 10 minutes. Set `0` to disable background scrubbing. Inspect results via `GET /_awanfs/scrub` and `awanfs_corrupt_needles_total`.

## 4. Size `--memory-budget`

`--memory-budget <SIZE>` (`AWANFS_MEMORY_BUDGET`, e.g. `256MiB`, `4GiB`) caps total server memory across two equal halves:

1. **Read/index half (50%):** Payload cache (`<= 4 MiB` objects) minus the spill index cache (`min(cache / 4, 64 MiB)`).
2. **Write/stream half (50%):** In-flight request body buffers and streaming GET read buffers.

When `--memory-budget` is omitted, `awanfs` selects a quarter of the container `memory.max` or host `MemTotal`, clamped between `128 MiB` and `2 GiB` (`2 GiB` fallback when neither is readable). The selected budget is printed at startup and exported as `awanfs_memory_budget_bytes`.

### Handling admission rejections (`503 SlowDown`)

A buffered request (`PutObject` or `UploadPart` that is not streamed, or an XML body) is admitted only if its bytes fit in the in-flight half; otherwise it waits up to `100 ms` and is rejected with `503 SlowDown` (`Retry-After` header set). Streaming GET buffers also draw from this half and drain on completion or disconnect.

Track pressure via Prometheus:

- `awanfs_memory_bodies_in_use_bytes` (`gauge`): bytes currently held by admitted in-flight bodies.
- `awanfs_memory_bodies_rejected_total` (`counter`): requests rejected with `503 SlowDown`.

If you observe `503 SlowDown` under normal concurrency, increase `--memory-budget`, use multipart uploads (`> 4 MiB` objects stream without buffering whole objects in memory), or bound client concurrency with `--max-connections`.

### Linux glibc allocator retention

On Linux with glibc, `awanfs` fixes `M_MMAP_THRESHOLD` at `128 KiB` at startup so freed large buffers return to the OS instead of remaining in the process heap (`#127`). If you intentionally set `MALLOC_MMAP_THRESHOLD_` in the environment, `awanfs` leaves the threshold at your chosen value and notes that in the startup banner.
