# Configuration

`awanfs --help` (or `-h`) lists every option. Every setting, flag, and environment variable, with its default and what else it sets, is in [`features.toml`](../features.toml) (`[[setting]]`) and the Settings table of [`FEATURES.md`](../FEATURES.md#settings) (#494).

For SSE-S3 and SSE-KMS key files, rotation, health/metrics endpoints, and logging/tracing exports, see [Operations](operations.md).

## Network, TLS, and Concurrency

- The server listens on `127.0.0.1` only. `--listen 0.0.0.0` (or `AWANFS_LISTEN`) opens it to the network.
- HTTPS: `--cert cert.pem --key key.pem` (or `AWANFS_TLS_CERT`/`AWANFS_TLS_KEY`) serves TLS with HTTP/1.1 and HTTP/2 on the port, and no plain HTTP unless `--http-port <port>` adds a plain listener. A renewed certificate is picked up within 60 s of the files changing, or at once on SIGHUP (Unix); a broken file keeps the old certificate.
- Client certificates (mTLS, #360): `--client-ca ca.pem` (or `AWANFS_CLIENT_CA`) verifies client certificates against the CAs in the PEM file. A user in `--config` with `client_cert_uri = "spiffe://example.org/ns/app/sa/writer"` is the user a verified certificate with that exact URI SAN authenticates as, without a SigV4 signature; its policy applies as for its keys. A URI names one user (a second use stops the server at startup). `--client-cert optional` (the default, or `AWANFS_CLIENT_CERT`) lets clients without a certificate use SigV4 or anonymous access as before; `required` fails the handshake of a connection without one. An expired certificate, one from another CA or one without the clientAuth key usage fails the handshake. A certificate that names no user, or a request signed as a different user than its certificate names, gets `403 AccessDenied`. Both flags need `--cert`/`--key`. The CA file reloads like the certificate (60 s, or SIGHUP); a broken file keeps the old CAs.
- `--worker-threads <n>` (or `AWANFS_WORKER_THREADS`) sets the number of request worker threads. By default it is the number of cores the process may run on: on Windows the cores in its affinity mask, on Linux what `available_parallelism` reports (affinity and cgroup quota). The server prints the count and its source at startup (#456).
- `--max-connections <n>` (or `AWANFS_MAX_CONNECTIONS`) caps open client connections at `n`, leaving additional connections in the kernel's accept queue until an open one closes. Default `0` means no limit. The server prints `Max connections: <n>` or `Max connections: no limit` at startup (#532).
- `--body-idle-timeout 20s` sets how long a request may go without sending the next body frame before the server closes it with `408 RequestTimeout` (default `20s`; accepts `s` or `ms`). Request headers have a 20 s idle timeout.

## Authentication, IAM Users, and Production Profile

- Requests are checked with AWS Signature Version 4, in the `Authorization` header or as a presigned URL, against `AWANFS_ACCESS_KEY`/`AWANFS_SECRET_KEY`. A body whose SHA-256 differs from `x-amz-content-sha256` is refused.
- `--allow-ssec-over-http` (or `AWANFS_ALLOW_SSEC_OVER_HTTP=1`) permits SSE-C customer-provided key headers over plain HTTP, for use behind a TLS-terminating proxy or in plain-HTTP conformance suites. Off by default: SSE-C headers over plain HTTP return `400 InvalidRequest` unless TLS is enabled (`--cert`/`--key`). When enabled, startup prints `SSE-C over plain HTTP: allowed` (#543).
- Several users with policies: `--config awanfs.toml` (or `AWANFS_CONFIG`). The file holds secrets, so on Unix the server refuses it unless only its owner can read it (`chmod 600`). Each user has an AWS-style policy (Effect Allow/Deny, Action and Resource with `*` and `?`; Condition, Principal and NotAction are refused rather than ignored) and belongs to an `account` (defaulting to `name`, so two users with the same `account` share bucket/object ownership, and removing a user leaves account-owned data intact). Optional `id` (defaults to SHA-256 of `name`), `display_name`, and `email` fields identify the user in S3 responses and test configs. Explicit Deny wins. The file reloads within 60 s of a change, or on SIGHUP. The `AWANFS_ACCESS_KEY` pair, if set, acts as the `"root"` account.
  ```toml norun: IAM user configuration snippet
  [[users]]
  name = "reader"
  account = "team-a" # optional; defaults to name
  id = "reader-id" # optional; defaults to SHA-256 of name
  display_name = "Reader" # optional
  email = "reader@example.com" # optional
  access_key = "AKREADER"
  secret_key = "change-me"
  policy = '''{"Statement": [{"Effect": "Allow", "Action": ["s3:GetObject", "s3:ListBucket"],
                              "Resource": ["arn:aws:s3:::photos", "arn:aws:s3:::photos/*"]}]}'''
  ```
  A fuller starter file, with two accounts, a read-only user and a compressed bucket, is [`deploy/awanfs.example.toml`](../deploy/awanfs.example.toml); a test loads it with the server's parser.
- `--allow-anonymous` (or `AWANFS_ALLOW_ANONYMOUS=1`) also accepts unsigned requests, for local tests and benchmarks. Without keys and without that flag the server refuses to start (exit code 2). It is refused together with users in `--config` (also exit code 2): unsigned requests are not checked against any policy, so anyone reaching the port would get more access than the users you restricted (#130).
- `--profile production` (or `AWANFS_PROFILE=production`) refuses to start, exit code 2, with one line per reason, when:
  - anonymous access is on;
  - TLS is off, or `--http-port` serves plain HTTP next to it;
  - the root secret or a user's secret is a published default or shorter than 32 bytes;
  - the server binds every interface without TLS;
  - `--durability` is `fast`.

  The health endpoints answer `x-awanfs-profile`, and `/_awanfs/metrics` exports `awanfs_profile{profile="..."}` (#358).
- For SSE-S3 (`--sse-master-key-file`) and SSE-KMS (`--sse-kms-keys-file`), see [Encryption Keys and Rotation](operations.md#encryption-keys-and-rotation).

## Durability, Boot Verification, and Storage

- `--durability group|fast|strict` (or `AWANFS_DURABILITY`) sets when a write is acknowledged. After a power cut:
  - `group` (default): every acknowledged PUT, DELETE and multipart completion is kept. Writers wait for a shared sync of the volume and its journal; concurrent writers share one.
  - `fast`: writes are acknowledged before they reach the disk and a background thread syncs once a second, so about the last second of acknowledged writes can be lost. For caches and data you can fetch again.
  - `strict`: each write is synced on its own before the answer. Slowest; no batching.
  A killed process (no power cut) loses nothing acknowledged in `group` or `strict`. In `fast`, an acknowledged write that sits after a gap (a failed write or an abandoned upload) survives a killed process only once the next background sync has run, because a restart steps over a gap through journal records, which a sync writes (#412). A clean stop (Ctrl-C, SIGTERM) syncs every volume first.
- Startup reads each volume's needle headers and checks the payload CRC only of needles its journal does not record (#412). `--verify-payloads-at-boot` (or `AWANFS_VERIFY_PAYLOADS_AT_BOOT=1`) checks every payload instead: slower, reading every stored byte. **Upgrading from a build before #412:** stop the old server cleanly (Ctrl-C or SIGTERM), or start the new one once with `--verify-payloads-at-boot`. An older build wrote journal records before its syncs, so after a crash its journal can name a needle that never reached the disk whole.
- Compaction: on by default (`--auto-compaction on|off`, or `AWANFS_AUTO_COMPACTION`), every 10 minutes for volumes with at least 20% dead bytes; on Linux filesystems that support reflinks (XFS, Btrfs), live needles are cloned via `ioctl(FICLONERANGE)` without copying payload bytes, falling back automatically to sector-aligned read+write (at most `--compaction-rate <MB/s>`, or `AWANFS_COMPACTION_RATE_MB`, default `50`, `0` = no limit) on unsupported filesystems (ext4, tmpfs, Windows NTFS) or per-call errors (#104, #524).
- `--scrub-mib-per-sec <n>` (or `AWANFS_SCRUB_MIB_PER_SEC`, default `10`) caps the background needle scrub read rate in MiB/s; `0` disables the background scrub (#155).
- Lifecycle rules are applied by a background sweep every 1/24 of a lifecycle day: hourly by default, so an object can outlive its expiration by up to an hour. A pass costs about 2.8 s of CPU per million objects under a rule ([`measurements/2026-11-27-lifecycle-sweep-cost.md`](../measurements/2026-11-27-lifecycle-sweep-cost.md), #486). `--lifecycle-day-seconds <n>` (test use only, default `86400`; the server warns when it is set) shortens the day, and the sweep with it, down to every 500 ms.

## Memory Budget

- `--memory-budget 256MiB` (or `AWANFS_MEMORY_BUDGET`) caps what the server holds in memory: half bounds the payload cache, half is for in-flight request and streaming read buffers. A request whose body is read into memory (a PUT or UploadPart that is not streamed, or an XML body) is admitted only when its bytes fit in that half; otherwise it waits up to 100 ms and is then refused with 503 `SlowDown`. Streaming GET read buffers also account against this budget and wait for buffers to drain on completion or disconnect. `awanfs_memory_bodies_in_use_bytes` and `awanfs_memory_bodies_rejected_total` show it. Without it the budget is a quarter of the container's `memory.max` or the machine's `MemTotal`, held between 128 MiB and 2 GiB; where neither is readable it is 2 GiB, which leaves the cache at the 1 GiB it had before. The startup line and `awanfs_memory_budget_bytes` in `GET /_awanfs/metrics` say which it was. On Linux with glibc the server also fixes the allocator's mmap threshold at 128 KiB, so freed large buffers go back to the OS instead of staying in the heap (set `MALLOC_MMAP_THRESHOLD_` to choose your own); the startup line says so.

## Bucket, Region, and Misc Switches

- `--region <name>` (or `AWANFS_REGION`, default `us-east-1`) is the region GetBucketLocation answers and CreateBucket's LocationConstraint must match.
- `--default-bucket-ownership` (or `AWANFS_DEFAULT_BUCKET_OWNERSHIP`) sets the default Object Ownership Controls setting (default `BucketOwnerEnforced`).
- `--allow-small-parts` accepts multipart parts under 5 MiB before the last one (off by default; for benchmarks).
- The per-request log on stderr (one JSON line per request) is on by default; `AWANFS_LOG=off` turns it off.
- `--per-bucket-metrics` (or `AWANFS_PER_BUCKET_METRICS=1`) keeps the `awanfs_bucket_*` gauges above 1000 buckets, where they stop by default.
- Internal volume/I/O measurement variables (listed in [`FEATURES.md`](../FEATURES.md#settings)): `AWAN_SPARSE_VOLUME=1` (opt into legacy 32 GiB sparse volume files instead of growing volumes), `AWAN_VOLUME_GROWTH_STEP` (default `256 MiB`), `AWAN_READ_CHUNK` (default `1 MiB`), `AWAN_READ_AHEAD` (`1..8`, default `1`), `AWAN_DIRECT_READ_MIN` (off by default), and `AWAN_DIRECT_IO=1`.
