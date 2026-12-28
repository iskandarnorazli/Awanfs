# Operations

## Docker and Docker Compose

Run the hardened Distroless container image (`gcr.io/distroless/cc-debian12`, UID/GID `10001:10001`) or launch the bundled AwanFS + Prometheus + Grafana stack ([`deploy/compose/docker-compose.yml`](../deploy/compose/docker-compose.yml)) using [Run in Docker and Monitor](how-to/docker-and-monitoring.md).

## Linux `systemd` Service

Install `awanfs`, configure `/etc/awanfs/awanfs.env` (`chmod 0600`), and enable [`deploy/systemd/awanfs.service`](../deploy/systemd/awanfs.service) by following [System Services: Linux `systemd`](how-to/services.md#linux-systemd-service).

## Windows Service

Register, start, stop, and inspect the native `NT SERVICE\awanfs` Windows Service with `awanfs.exe service install|start|status|stop|uninstall` using [System Services: Windows Service](how-to/services.md#windows-service).

## Homebrew Service

Install the in-repo Homebrew formula ([`packaging/homebrew/awanfs.rb`](../packaging/homebrew/awanfs.rb)), initialize a `0600` config file, and run `brew services start|restart|stop awanfs` using [System Services: Homebrew Service](how-to/services.md#homebrew-service-macos--linux).

## Self-Update

Check for and install checksum-verified (and optionally Ed25519-verified) standalone binary updates with `awanfs update` using [Upgrade and Roll Back](how-to/upgrade.md).

## Stopping

Ctrl-C, SIGTERM, or Windows SCM `Stop` / `Shutdown` (Ctrl-Break, console close or system shutdown on Windows) marks the server not ready, stops accepting connections, lets requests in flight finish (up to 30 s), syncs every volume and exits 0.

## Backup and Restore

Take a filesystem snapshot of the data directory while the server runs (btrfs, LVM, ZFS, a cloud disk, or Volume Shadow Copy on Windows); never `cp` or `rsync` it while the server writes. [`how-to/backup.md`](how-to/backup.md) has the commands; CI tests the btrfs procedure (#674).

## Health, Metrics, Logs, and Traces

Configure `/_awanfs/health/*`, `/_awanfs/metrics`, `/_awanfs/scrub`, `--admin-listen`, `--access-log`, `--otlp-endpoint`, Grafana dashboards, and Prometheus alert rules via [Docker and Monitoring](how-to/docker-and-monitoring.md), and see [Admin HTTP API](reference/admin-api.md) and [Prometheus Metrics](reference/metrics.md) for full schemas.

## Encryption Keys and Rotation

Generate 256-bit local master keys (`--sse-master-key-file`, `--sse-kms-keys-file`), enable bucket default encryption, and rotate keys without downtime by following [Encryption Setup and Key Rotation](how-to/encryption.md).

## Storage Internals and Module Index

- **Metadata index ([`metadata-index`](../features.toml#L2110)):** [`ObjectMeta`](../server/src/meta_index.rs#L15-L26) is `64` bytes per in-memory row (`key_hash`, `bucket_flags`, `vol_offset`, `size`, `etag_hi`, `etag_lo`, `created_at`, `key_slice`) indexing 1,000,000 objects in ~40 MB of RAM, backed by an append-only `key_arena`, `HashMap<(u32, u64), Vec<usize>>` collision chains, per-bucket `BTreeMap` key index, and leveled [`SpillIndex`](../server/src/spill.rs) segments under `meta/` for keys past the in-memory limit (plus key/index structures in heap).
- **Growing volumes ([`volume-format`](../features.toml#L2188)):** Format-4 needle files (`volume_NNNN.dat` + `.idx`, read-compatible with Format-1 through Format-3) grow as written up to `32 GiB` (same layout on every platform per decision 52; `AWAN_SPARSE_VOLUME=1` opts into 32 GiB sparse pre-allocation, which previously cost 7.75 ms per commit on Windows and is kept only for existing sparse directories). Reads use positioned OS page-cache calls (`pread` / `seek_read`, `#612`) so file pages stay outside uncontrolled `mmap` pinning, and `compaction.rs` runs in the background on volumes at least 20% dead at up to `--compaction-rate`. On restart, the store replays `buckets.manifest` and scans `volume_*.dat` using `.idx` to skip unjournaled gaps and verify unjournaled tail CRCs, truncating torn tails back to a 4096-byte boundary (`#412`).
- **Staged multipart ([`multipart`](../features.toml#L1009)):** `UploadPart` writes `.staging/<upload-id>/part_<num>.dat` files in parallel (avoiding Windows kernel `FO_SYNCHRONOUS_IO` lock contention on shared volume handles). `CompleteMultipartUpload` keeps part payloads in `.staging/` and records an `AWNMPU1` manifest needle in the active volume so recovery rebuilds the object; `AbortMultipartUpload` removes staged files.
- **Streaming digests and bounded reads:** `StreamingDigest` computes MD5 and Castagnoli CRC32C in one pass with runtime SSE4.2 / AVX2 / ARMv8 CRC detection and a 256-entry lookup table fallback (`test_streaming_put_object_computes_digests_during_ingest`). `PayloadCache` and `SingleFlight` serve buffered reads `<= 4 MiB` via positioned reads into bounded cache entries (`--memory-budget`: `total/2` for cache minus `min(cache/4, 64 MiB)` spill cache; `2 GiB` fallback). Objects and multipart objects `> 4 MiB` stream via positioned page-cache reads (`PreadBody`).

Modules in [`server/src/`](../server/src/):
- [`server/src/meta_index.rs`](../server/src/meta_index.rs): Columnar Struct-of-Arrays (SoA) table storing 64-byte packed metadata records with hash-chain lookup, ordered per-bucket `BTreeMap`, and contiguous key arena.
- [`server/src/volume.rs`](../server/src/volume.rs): 4096B sector-aligned WORM needle volume manager (growing volumes; `open_sparse` for volumes made sparse before decision 52), crash recovery scanner, needle verification, and `VolumeEvent` lifecycle providing read isolation during rollover and compaction.
- [`server/src/direct_io.rs`](../server/src/direct_io.rs): Sector-aligned buffer allocations (`AlignedBuffer`), Windows `FSCTL_SET_SPARSE` direct controls, and lock-free positional I/O (`seek_read` / `seek_write`).
- [`server/src/multipart.rs`](../server/src/multipart.rs): High-concurrency S3 Multipart Upload manager tracking parallel staged part files, extent metadata, and zero-copy part concatenation.
- [`server/src/digest.rs`](../server/src/digest.rs): Real-time dual-hasher pipeline concurrently calculating MD5 and Castagnoli CRC32C over streaming TCP frames with AVX2/SSE4.2 detection and software table fallback.
- [`server/src/s3_api.rs`](../server/src/s3_api.rs): S3 REST API router supporting Virtual-Host and Path-Style routing, bucket CRUD, object CRUD, RFC 9110 Range/If-Range GETs, and commit-time key-locked conditional writes and deletes.
- [`server/src/sigv4.rs`](../server/src/sigv4.rs) & [`server/src/aws_chunked.rs`](../server/src/aws_chunked.rs): AWS Signature Version 4 HMAC-SHA256 signature calculator, presigned URL validator, and `aws-chunked` streaming decoder with chained chunk-signature and trailer verification.
- [`server/src/compaction.rs`](../server/src/compaction.rs): Automated volume garbage collection copying live needles into fresh volume files to reclaim tombstoned storage.
