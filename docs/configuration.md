# Configuration

`awanfs --help` (or `-h`) lists every option. Every setting, flag, and environment variable, with its default and what else it sets, is in [`features.toml`](../features.toml) (`[[setting]]`) and the Settings table of [`FEATURES.md`](../FEATURES.md#settings) (#494).

For SSE-S3 and SSE-KMS key files, rotation, health/metrics endpoints, and logging/tracing exports, see [Operations](operations.md).

## Network, TLS, and Concurrency

- The server listens on `127.0.0.1` only. `--listen 0.0.0.0` (or `AWANFS_LISTEN`) opens it to the network.
- HTTPS and mTLS: configure `--cert` / `--key`, optional `--http-port`, client certificate verification (`--client-ca`, `--client-cert`, `client_cert_uri`), and automatic 60 s / `SIGHUP` certificate reload in [Configure TLS and Client Certificates (mTLS)](how-to/tls.md).
- `--worker-threads <n>` (or `AWANFS_WORKER_THREADS`) sets the number of request worker threads. By default it is the number of cores the process may run on: on Windows the cores in its affinity mask, on Linux what `available_parallelism` reports (affinity and cgroup quota). The server prints the count and its source at startup (#456).
- `--max-connections <n>` (or `AWANFS_MAX_CONNECTIONS`) caps open client connections at `n`, leaving additional connections in the kernel's accept queue until an open one closes. Default `0` means no limit. The server prints `Max connections: <n>` or `Max connections: no limit` at startup (#532).
- `--website-listen <addr:port>` (or `AWANFS_WEBSITE_LISTEN`) starts an opt-in dedicated plain-HTTP static website listener separate from the S3 API port (#904). Resolution precedence is `<bucket>.s3-website.<host>` / `<bucket>.s3-website-<region>.<host>`, then `<bucket>.localhost`, then path-style `/<bucket>/<key>`. Only `GET` and `HEAD` are permitted (`405 Method Not Allowed` with `Allow: GET, HEAD` for all other methods); malformed `Host` headers, `../` traversal, backslashes, colons (`::$DATA`), and CRLF redirect targets are rejected. Requests require a bucket `?website` configuration (`404 NoSuchWebsiteConfiguration` otherwise), enforce Public Access Block (`restrict_public_buckets` -> `403 AccessDenied`, `ignore_public_acls`), and require anonymous public-read visibility (fail-closed `403` on private buckets even under `--allow-anonymous`). Disabled by default under `--profile production`; when explicitly enabled under `--profile production`, startup emits a warning to terminate TLS at a reverse proxy or CDN.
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
  - `--durability` is `fast`;
  - durable storage is off (neither `--data-dir` nor `--pool-dirs` is set — volatile RAM mode is forbidden);
  - `--listen` is non-loopback without a loopback `--admin-listen` (or `--admin-listen` binds a non-loopback address);
  - test-only flags (`--lifecycle-day-seconds` or `--allow-small-parts`) are set;
  - `--allow-ssec-over-http` is set;
  - `--sse-kms-keys-file` is set in `--features kms-external` builds without `--sse-kms-allow-local-file-in-production` (`#899`).

  The health endpoints answer `x-awanfs-profile`, and `/_awanfs/metrics` exports `awanfs_profile{profile="..."}` (#358).
- For SSE-S3 (`--sse-master-key-file`) and SSE-KMS (`--sse-kms-keys-file`), see [Encryption Keys and Rotation](operations.md#encryption-keys-and-rotation).

## Durability, Boot Verification, and Storage

- **Durability, boot verification, compaction, and scrub:** See [Durability, Compaction, Scrub, and Memory Budget](how-to/memory-and-durability.md) for choosing `--durability group|fast|strict`, `--verify-payloads-at-boot`, `--auto-compaction` / `--compaction-rate` / `--reclaim-within`, and `--scrub-mib-per-sec`. For upgrading from a build older than `#412`, see [Upgrade and Roll Back](how-to/upgrade.md).
- **Lifecycle sweep:** Rules configured via `PutBucketLifecycleConfiguration` are evaluated every `1/24` of a lifecycle day (hourly by default; ~2.8 s CPU per million objects in [`measurements/2026-11-27-lifecycle-sweep-cost.md`](../measurements/2026-11-27-lifecycle-sweep-cost.md), `#486`), or faster in tests via `--lifecycle-day-seconds`. See [Configure Bucket Lifecycle Rules](how-to/lifecycle.md).

## Memory Budget

- `--memory-budget` (`AWANFS_MEMORY_BUDGET`) splits available RAM 50/50 between the payload/spill cache and in-flight request/streaming buffers, defaulting to a quarter of `memory.max` or `MemTotal` (`128 MiB..2 GiB`, `2 GiB` fallback). See [Size `--memory-budget`](how-to/memory-and-durability.md#4-size---memory-budget) for `503 SlowDown` sizing and Linux `MALLOC_MMAP_THRESHOLD_` tuning.

## Bucket, Region, and Misc Switches

- `--region <name>` (or `AWANFS_REGION`, default `us-east-1`) is the region GetBucketLocation answers and CreateBucket's LocationConstraint must match.
- `--default-bucket-ownership` (or `AWANFS_DEFAULT_BUCKET_OWNERSHIP`) sets the default Object Ownership Controls setting (default `BucketOwnerEnforced`).
- `--etag-mode md5|write-unique` (or `AWANFS_ETAG_MODE`, default `md5`) selects how object ETags are derived on write; `write-unique` derives strong RFC 9110 opaque per-write ETags incorporating a monotonic write generation and 128-bit CSPRNG salt to prevent `A -> B -> A` `If-Match` CAS collisions on identical payloads (#898).
- `--sendfile-min <size|off>` (or `AWAN_SENDFILE_MIN`, Linux only, default `off`) opts into zero-copy Linux `sendfile(2)` transmission for unencrypted, uncompressed plain-HTTP/1.1 Full GETs of at least `<size>` (must be strictly `> 4 MiB`, e.g. `5MiB` or `16MiB`; values `<= 4 MiB` or malformed strings fail closed with exit code `2`). By default, Full GETs stay on the Decision 46 CRC32C-verifying streaming path, while unencrypted plain-HTTP/1.1 Range GETs `> 4 MiB` (already exempt from payload read-CRC under Decision 46) use `sendfile(2)` automatically on Linux. Needle header magic, `header_crc32c`, `bucket_id`, payload bounds, and `scrub.is_bad` remain verified before response headers are sent; TLS, HTTP/2, `HEAD`, `<= 4 MiB`, SSE-C/SSE-S3/SSE-KMS, compressed, and erasure-coded objects always bypass `sendfile(2)`. On non-Linux platforms, `--sendfile-min` validates fail-closed and logs a no-op startup warning (#767).
- `--allow-small-parts` accepts multipart parts under 5 MiB before the last one (off by default; for benchmarks).
- The per-request log on stderr (one JSON line per request) is on by default; `AWANFS_LOG=off` turns it off.
- `--per-bucket-metrics` (or `AWANFS_PER_BUCKET_METRICS=1`) keeps the `awanfs_bucket_*` gauges above 1000 buckets, where they stop by default.
- Internal volume/I/O measurement variables (listed in [`FEATURES.md`](../FEATURES.md#settings)): `AWAN_SPARSE_VOLUME=1` (opt into legacy 32 GiB sparse volume files instead of growing volumes), `AWAN_VOLUME_GROWTH_STEP` (default `256 MiB`), `AWAN_READ_CHUNK` (default `1 MiB`), `AWAN_READ_AHEAD` (`1..8`, default `1`), `AWAN_DIRECT_READ_MIN` (off by default), and `AWAN_DIRECT_IO=1`.
