# Operations

## Docker and Docker Compose

Build and run directly with Docker:

```bash norun: docker build and foreground container run (verified in docker.yml)
docker build -t awanfs .
docker run --read-only --cap-drop=ALL --security-opt no-new-privileges --pids-limit 256 \
  -p 9000:9000 -v awanfs-data:/data -e AWANFS_ACCESS_KEY=mykey -e AWANFS_SECRET_KEY=mysecret awanfs
```

[`Dockerfile`](../Dockerfile) (built by [`.github/workflows/docker.yml`](../.github/workflows/docker.yml)) compiles `awanfs`, runs it on `gcr.io/distroless/cc-debian12` as `10001:10001` (no shell or package manager; all writes stay under `/data`), sets `ENV AWANFS_LISTEN=0.0.0.0`, and invokes `ENTRYPOINT ["/usr/local/bin/awanfs", "--port", "9000", "--data-dir", "/data"]`:

```yaml norun: Docker Compose configuration snippet
services:
  awanfs:
    build: .
    container_name: awanfs
    read_only: true
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    pids_limit: 256
    ports:
      - "9000:9000"
    environment:
      - AWANFS_ACCESS_KEY=s3admin
      - AWANFS_SECRET_KEY=s3secret
    volumes:
      - awanfs_data:/data
    restart: unless-stopped

volumes:
  awanfs_data:
```

Pass `--build` on first run or pull a tagged image if published by [`.github/workflows/docker.yml`](../.github/workflows/docker.yml). Because the distroless image has no shell or `curl`, probe `http://127.0.0.1:9000/_awanfs/health/ready` from the host or orchestrator rather than an in-container `CMD-SHELL` healthcheck. Note: [`Dockerfile`](../Dockerfile) hardcodes `--port 9000 --data-dir /data` via `ENTRYPOINT`, so `S3_PORT` / `S3_DATA_DIR` are overridden unless `--entrypoint` is replaced.

## Linux `systemd` Service

Install `awanfs` to `/usr/local/bin/awanfs`, copy [`deploy/systemd/awanfs.service`](../deploy/systemd/awanfs.service) to `/etc/systemd/system/awanfs.service`, and create `/etc/awanfs/awanfs.env` (`chmod 0600`) with:

```ini norun: systemd environment file snippet
AWANFS_ACCESS_KEY=s3admin
AWANFS_SECRET_KEY=s3secret
# AWANFS_LISTEN=0.0.0.0
# AWANFS_DURABILITY=group
```

[`deploy/systemd/awanfs.service`](../deploy/systemd/awanfs.service) runs the binary as a hardened service with `DynamicUser=yes`, `StateDirectory=awanfs`, `ExecStart=/usr/local/bin/awanfs --port 9000 --data-dir /var/lib/awanfs`, `TimeoutStopSec=45`, and `LimitNOFILE=65536`. Both Docker and `systemd` stop with SIGTERM, which finishes requests in flight and syncs before exit.

## Windows Service

From an elevated Administrator PowerShell or Command Prompt, register and manage AwanFS as a native Windows service:

```powershell norun: requires elevated Administrator privileges and Windows SCM registration (verified in windows-service.yml)
awanfs.exe service install --port 9000 --data-dir C:\ProgramData\awanfs\data --config C:\ProgramData\awanfs\awanfs.toml
awanfs.exe service start
awanfs.exe service status
awanfs.exe service stop
awanfs.exe service uninstall
```

`service install` forwards all server flags (`--port`, `--listen`, `--data-dir`, `--config`, `--cert`, `--key`, `--durability`, `--allow-anonymous`, and any other `awanfs` options, resolving relative paths to absolute paths), registers service `awanfs` under the `NT SERVICE\awanfs` virtual account with `AutoStart` at boot and `Restart` recovery on failure, creates `%ProgramData%\awanfs\logs`, and grants `NT SERVICE\awanfs` read/write ACLs on `%ProgramData%\awanfs\logs` and `--data-dir` plus read ACLs on `--config`, `--cert`, `--key`, `--client-ca`, and SSE key files. Any `AWANFS_*` / `S3_*` environment variables present at install time (such as `AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`) are persisted for the service.

Service lifecycle events, listening addresses, errors, and `"clean shutdown"` are written to `%ProgramData%\awanfs\logs\awanfs-service.log` and the Windows Event Log (`Application`, source `awanfs`). `service uninstall` stops and removes the SCM registration while leaving `--data-dir` and logs intact.

On Linux and macOS, `awanfs service ...` prints `awanfs service is only supported on Windows` and exits `2`.

## Self-Update

Standalone binaries installed via `install.sh`, `install.ps1`, or release tarballs can check for and install updates over HTTPS (`#714`):

```bash norun: requires published GitHub release and replaces running binary
awanfs update --check
awanfs update
awanfs update --version v0.2.0
```

`awanfs update` performs these checks before replacing the running binary:

1. **Package and container guards:** Unless `--force` is passed, `awanfs update` refuses to overwrite binaries owned by `.deb` (`dpkg -S`), `.rpm` (`rpm -qf`), `/usr/bin/awanfs`, or running inside a container (`/.dockerenv`, `/run/.containerenv`, `container`, or container cgroups), printing the matching `apt`, `dnf`, or `docker pull` command instead.
2. **TLS and SHA-256 verification:** Downloads the release binary for the binary's compiled target (`x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, or `aarch64-apple-darwin`) and its `.sha256` file over HTTPS using system root CAs (`rustls-native-certs`). Refuses HTTP URLs and HTTP redirects, and aborts with the original binary untouched on any checksum mismatch.
3. **Optional Ed25519 signature verification:** When `AWANFS_UPDATE_PUBKEY` is set (64 hex chars, base64, or a file path), `awanfs update` also downloads `<asset>.sig` and verifies the Ed25519 signature over the downloaded binary before installing.
4. **Smoke check and atomic swap:** Runs `<new-bin> --version` on the staging file before swapping. On Unix it sets mode `0755` and atomically renames over the target executable; on Windows it moves the current executable to `<exe>.old`, moves the verified binary into place, and cleans `.old` best-effort.
5. **No automatic daemon restart:** `awanfs update` never restarts a running service or daemon automatically; after replacing the binary, restart the service manually (`sudo systemctl restart awanfs` on Linux, or `awanfs service stop` followed by `awanfs service start` on Windows).

Optional environment overrides: `AWANFS_UPDATE_BASE_URL` (override release base URL for private mirrors), `AWANFS_UPDATE_CA_FILE` (PEM root CA file for TLS), and `AWANFS_UPDATE_PUBKEY` (require Ed25519 `.sig` verification).

## Stopping

Ctrl-C, SIGTERM, or Windows SCM `Stop` / `Shutdown` (Ctrl-Break, console close or system shutdown on Windows) marks the server not ready, stops accepting connections, lets requests in flight finish (up to 30 s), syncs every volume and exits 0.

## Backup and Restore

Take a filesystem snapshot of the data directory while the server runs (btrfs, LVM, ZFS, a cloud disk, or Volume Shadow Copy on Windows); never `cp` or `rsync` it while the server writes. [`how-to/backup.md`](how-to/backup.md) has the commands; CI tests the btrfs procedure (#674).

## Health, Metrics, Logs, and Traces

- Health probes and scrub report, without authentication: `GET /_awanfs/health/live` (200 while the process serves), `GET /_awanfs/health/ready` (200, or 503 with the reason), and `GET /_awanfs/scrub` (JSON report of the latest background scrub pass counts and any bad needles). `_` cannot appear in a bucket name, so these paths never shadow a bucket. Every admin endpoint, its answers and the scrub report's fields are in [`admin-openapi.yaml`](admin-openapi.yaml) (OpenAPI 3.1, checked against the router by a test, #661).
- Prometheus metrics, without authentication: `GET /_awanfs/metrics` (requests and latency per S3 operation, bytes in and out, volume use, payload cache hits, the disk and copy counters from [`server/src/work.rs`](../server/src/work.rs), integrity counters `awanfs_read_checksum_failures_total`, `awanfs_corrupt_needles_total`, and `awanfs_scrub_pass_duration_seconds`, and `awanfs_log_lines_dropped_total`: the per-request log on stderr is written by a background thread, so a stderr nobody reads costs log lines, counted there, and never stalls requests).
- To keep these endpoints off the S3 ports, start with `--admin-listen 127.0.0.1:9001` (or `AWANFS_ADMIN_LISTEN`): `/_awanfs/` is then served only on that plain-HTTP address, and the S3 ports answer it with 404. On stop, readiness turns to 503 there while S3 requests finish, then it closes (#631).
- Dashboards and alerts: [`deploy/grafana/awanfs-dashboard.json`](../deploy/grafana/awanfs-dashboard.json) (Grafana) and [`deploy/prometheus/alerts.yml`](../deploy/prometheus/alerts.yml) (Prometheus rules), both built on `/_awanfs/metrics`.
- Access log (off by default): `--access-log <file>` or `--access-log -` for stdout (or `AWANFS_ACCESS_LOG`) writes one line per request in the Amazon S3 server access log format: requester access key, operation, bucket, key, status, error code, bytes, time, request ID. It is written by a background thread through a bounded 4,096-line queue, so a slow or full log target never stalls requests: lines that do not fit are dropped and counted in `awanfs_log_lines_dropped_total`. It is a log, not an audit record.
- Traces (off by default): `--otlp-endpoint http://collector:4318` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) exports a span per request, with child spans for volume writes and syncs, over OTLP/HTTP JSON to Tempo, Jaeger or an OpenTelemetry Collector. A W3C `traceparent` header continues the caller's trace.

## Encryption Keys and Rotation

- `--sse-master-key-file <path>` (or `AWANFS_SSE_MASTER_KEY_FILE=<path>`) loads one or more 256-bit local master keys (one 64-hex or 44-char base64 key per non-empty line, `#` starts a comment; a file of exactly 32 raw bytes is read as a single legacy key; duplicate keys are refused at startup) used to wrap per-object SSE-S3 DEKs (`x-amz-server-side-encryption: AES256` and `/?encryption` bucket default encryption). New writes use the first key and store an 8-byte key fingerprint bound in the wrap AAD (`TAG_SSE` mode 2 version 2, #598). To rotate the master key without downtime, prepend the new key as the first line while keeping the old key below it across a restart (so existing v1 and v2 objects remain readable while new writes use the new key), and remove the old key only after no object still uses it (re-encrypt by copying objects with `CopyObject` before retiring the old key). Without `--sse-master-key-file`, requests that require SSE-S3 return `501 NotImplemented` (#121). On Unix the file must be mode `600` (`chmod 600 <path>`): the server refuses to start when group or others can read it, as it does for `--sse-kms-keys-file` (#602).
- `--sse-kms-keys-file <path>` (or `AWANFS_SSE_KMS_KEYS_FILE=<path>`) loads named 256-bit local KMS keys from a TOML `[keys]` table (`"key-id" = "<64 hex or 44-char base64>"`) used to wrap per-object SSE-KMS DEKs (`x-amz-server-side-encryption: aws:kms` and `/?encryption` bucket default `aws:kms` encryption). Without it, requests that require SSE-KMS return `501 NotImplemented` (#121).

## Storage Internals and Module Index

- **Metadata index ([`metadata-index`](../features.toml#L1130)):** [`ObjectMeta`](../server/src/meta_index.rs#L15-L26) is `64` bytes per in-memory row (`key_hash`, `bucket_flags`, `vol_offset`, `size`, `etag_hi`, `etag_lo`, `created_at`, `key_slice`) indexing 1,000,000 objects in ~40 MB of RAM, backed by an append-only `key_arena`, `HashMap<(u32, u64), Vec<usize>>` collision chains, per-bucket `BTreeMap` key index, and leveled [`SpillIndex`](../server/src/spill.rs) segments under `meta/` for keys past the in-memory limit (plus key/index structures in heap).
- **Growing volumes ([`volume-format`](../features.toml#L1138)):** Format-3 needle files (`volume_NNNN.dat` + `.idx`) grow as written up to `32 GiB` (same layout on every platform per decision 52; `AWAN_SPARSE_VOLUME=1` opts into 32 GiB sparse pre-allocation, which previously cost 7.75 ms per commit on Windows and is kept only for existing sparse directories). Reads go through a memory mapping redone when a read reaches past it, and `compaction.rs` runs in the background on volumes at least 20% dead at up to `--compaction-rate`. On restart, the store replays `buckets.manifest` and scans `volume_*.dat` sequentially, truncating torn tails back to a 4096-byte boundary.
- **Staged multipart ([`multipart`](../features.toml#L536)):** `UploadPart` writes `.staging/<upload-id>/part_<num>.dat` files in parallel (avoiding Windows kernel `FO_SYNCHRONOUS_IO` lock contention on shared volume handles). `CompleteMultipartUpload` keeps part payloads in `.staging/` and records an `AWNMPU1` manifest needle in the active volume so recovery rebuilds the object; `AbortMultipartUpload` removes staged files.
- **Streaming digests and zero-copy range reads:** `StreamingDigest` computes MD5 and Castagnoli CRC32C in one pass with runtime SSE4.2 / AVX2 / ARMv8 CRC detection and a 256-entry lookup table fallback (`test_streaming_put_object_computes_digests_during_ingest`). `PayloadCache` and `SingleFlight` serve buffered reads `<= 4 MiB` via `Bytes::from_owner(MmapOwner(mmap)).slice(...)`, bounded by `--memory-budget` (`total/2` for cache minus `min(cache/4, 64 MiB)` spill cache; `2 GiB` fallback). Objects and multipart objects `> 4 MiB` stream via positioned page-cache reads (`PreadBody`).

Modules in [`server/src/`](../server/src/):
- [`server/src/meta_index.rs`](../server/src/meta_index.rs): Columnar Struct-of-Arrays (SoA) table storing 64-byte packed metadata records with open-addressing lookup and contiguous key arena.
- [`server/src/volume.rs`](../server/src/volume.rs): 4096B sector-aligned WORM needle volume manager (growing volumes; `open_sparse` for volumes made sparse before decision 52), crash recovery scanner, and needle verification.
- [`server/src/direct_io.rs`](../server/src/direct_io.rs): Sector-aligned buffer allocations (`AlignedBuffer`), Windows `FSCTL_SET_SPARSE` direct controls, and lock-free positional I/O (`seek_read` / `seek_write`).
- [`server/src/multipart.rs`](../server/src/multipart.rs): High-concurrency S3 Multipart Upload manager tracking parallel staged part files, memory-mapped extent caches, and zero-copy part concatenation.
- [`server/src/digest.rs`](../server/src/digest.rs): Real-time dual-hasher pipeline concurrently calculating MD5 and Castagnoli CRC32C over streaming TCP frames with AVX2/SSE4.2 detection and software table fallback.
- [`server/src/s3_api.rs`](../server/src/s3_api.rs): S3 REST API router supporting Virtual-Host and Path-Style routing, bucket CRUD, object CRUD, RFC 9110 Range GETs, and commit-time key-locked conditional writes and deletes.
- [`server/src/sigv4.rs`](../server/src/sigv4.rs): AWS Signature Version 4 HMAC-SHA256 signature calculator, chunked streaming decoder, and presigned URL validator.
- [`server/src/compaction.rs`](../server/src/compaction.rs): Automated volume garbage collection copying live needles into fresh volume files to reclaim tombstoned storage.
- [`server/src/mvcc.rs`](../server/src/mvcc.rs): Multi-version concurrency control providing read-isolation for in-flight requests while new versions are written.
