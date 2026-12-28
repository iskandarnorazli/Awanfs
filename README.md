<p align="center">
  <a href="https://iskandarnorazli.github.io/Awanfs/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark.svg">
      <img src="docs/assets/banner-light.svg" alt="AwanFS - Pure-Rust S3-Compatible Object Storage" width="100%">
    </picture>
  </a>
</p>

<p align="center">
  <strong>Pure-Rust S3-compatible object storage</strong> built on 4096-byte WORM needle volumes, a 64-byte columnar <code>ObjectMeta</code> index, and group-commit fsync durability.<br>
  Single-node binary, 4-drive JBOD with hybrid SIMD Reed-Solomon EC, and opt-in (<code>--features cluster</code>) 3-node quorum cluster under Apache-2.0.
</p>

<p align="center">
  <a href="https://github.com/iskandarnorazli/Awanfs/actions/workflows/ci.yml"><img src="https://github.com/iskandarnorazli/Awanfs/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://iskandarnorazli.github.io/Awanfs/"><img src="https://img.shields.io/badge/Website-AwanFS_Docs-0ea5e9?style=flat" alt="Website and Docs"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-6366f1?style=flat" alt="Apache-2.0"></a>
  <a href="tests/s3tests/passing.txt"><img src="https://img.shields.io/badge/Ceph_s3--tests-688_passing-10b981?style=flat" alt="688 Ceph s3-tests"></a>
  <a href="SECURITY.md"><img src="https://img.shields.io/badge/Security-Hardened_%26_Sandboxed-f97316?style=flat" alt="Security"></a>
</p>

<p align="center">
  <a href="https://iskandarnorazli.github.io/Awanfs/">Website</a> ·
  <a href="https://iskandarnorazli.github.io/Awanfs/docs/">Docs Book</a> ·
  <a href="docs/quickstart.md">Quickstart</a> ·
  <a href="docs/s3-compatibility.md">S3 Compatibility</a> ·
  <a href="docs/client-compatibility.md">Client Matrix</a> ·
  <a href="docs/migrate-from-minio.md">Migrate from MinIO</a> ·
  <a href="docs/benchmarks.md">Benchmarks</a> ·
  <a href="ARCHITECTURE.md">Architecture</a>
</p>

> **Latest release ([`v0.4.0`](https://github.com/iskandarnorazli/Awanfs/releases/tag/v0.4.0)):** Ships Format-4 WORM storage (`AWE2` + `TAG_SSE v3`, `#881`, read-compatible with Format-1 through Format-3), Linux `sendfile(2)` zero-copy large GETs (`#767`), multi-buffer SIMD MD5 batching (`#490`), SigV4 hot-path optimization (`#879`), `StorageEngine` slot/arena reclaim (`#849`), opt-in `--website-listen` static hosting (`#904`), `--event-sink` & `--security-audit-sink` (`#870`, `#901`), `--etag-mode write-unique` (`#898`), Homebrew packaging (`#658`), opt-in `--features cluster` end-to-end `--cluster` CLI with per-partition `AWN3` volumes and mTLS SPIFFE (`#897`), `--features kms-external` KMIP 2.1 + Helper RPC (`#899`), and `--features pq-tls` (`X25519MLKEM768`) + `--features worm-notary` (`Ed25519` + `ML-DSA-65`, `#900`).

---

## What AwanFS Ships Today

| Layer | Implementation (`v0.4.0`) | Key Details |
| :--- | :--- | :--- |
| **Single-Node Core** | Format-4 WORM volumes + 64-byte SoA index | 4096-byte aligned needles (`32 GiB` rollover, auto-compaction, `--reclaim-within`, background scrub, Format-1..4 read compatibility), `StorageEngine` row/arena reclaim (`#849`), leveled metadata spill segments, Linux `sendfile(2)` large GETs (`#767`), multi-buffer SIMD MD5 (`#490`), group-commit fsync (`group` default, `fast`, `strict`), and per-bucket durability (`#359`: `x-awanfs-durability` and `?durability`). |
| **4-Drive JBOD & Hybrid SIMD RS EC (`#27`)** | `--pool-dirs` / repeatable `--data-dir` | Small objects write whole needles across least-loaded drives with zero chunk-splitting write amplification. Objects `>= 5 MiB` stripe into per-drive CRC32C-verified `.ec` shards (`K+M`), transparently reconstruct on `GET`/`Range GET` across up to `M` drive dropouts, and return clean `503 ServiceUnavailable` on `M+1` failures. |
| **3-Node Quorum & Failover CAS (`#799`, `#897`, `--features cluster`)** | `openraft` control plane + per-partition `AWN3` volumes & `.rlog` (opt-in feature) | End-to-end `--cluster` CLI, rack-aware partition map, epoch-fenced leader leases, 3-replica quorum durability (`fast`/`group`/`strict`) with binary `AWNA` needle streaming and sealed-volume catch-up, reloadable peer mTLS + SPIFFE identity, linearizable conditional `PUT`/`DELETE` CAS across failover, and `OnceLock` zero-overhead single-node dispatch. |
| **S3 Features & Compliance** | Static website listener, SSE `AWE2`/KMS, WORM notary, clock-jump freeze | Bucket `?website` CRUD (`#801`) + opt-in `--website-listen` (`#904`), buffered S3 server access logs (`#802`), `--etag-mode write-unique` (`#898`), forward wall-clock jump freeze `> 15m` (`900s`) protecting lifecycle expiration and Object Lock `COMPLIANCE` (`#800`), `AWE2` + `TAG_SSE v3` encryption (`#881`), opt-in `--features kms-external` KMIP 2.1 / Helper RPC (`#899`), and `--features worm-notary` detached hybrid receipts (`#900`). |
| **Security & Operations** | Sandboxed binary, PQ-TLS, audit sinks, Homebrew & native services | SigV4 header/query/`aws-chunked` (optimized `#879`), DNS-rebinding `Host`/`Origin` `403` guard & `Cache-Control: no-store` on `/_awanfs/*`, TOML IAM policies, mTLS + SPIFFE SAN URI mapping (`#360`), opt-in `--features pq-tls` (`X25519MLKEM768`, `#900`), `--event-sink` & `--security-audit-sink` (`#870`, `#901`), Linux Landlock + seccomp `--sandbox`, Homebrew (`#658`), Distroless UID `10001` image, native Windows Service, Prometheus/Grafana, and OTLP traces. |
| **Verification & Conformance** | Formal models, fuzzing, fault injection, S3 suites | `688` Ceph `s3-tests`, `109 / 110` client SDK tasks (10 clients), `9 / 9` ecosystem adapters, `522 / 656` MinIO Mint, `29` wired FSMs, `87` TLA+ configs (`9` specs + `9` live post-commit traces, `146` AST-pinned Rust symbols), `22/22` Kani proofs, `43` libFuzzers, `266`-file `12`-layer fence check, SimFs & multi-node DST, `dm-flakey` crash harness, `ENOSPC` tmpfs recovery, Miri, and TSan. |

---

## Verified Numbers

### 4-CPU Linux Ratio vs MinIO (5 alternating `warp` runs, both syncing every PUT)

Source: CI run `49258868849` (AwanFS default `group` durability vs MinIO default erasure, Linux).

| Workload | AwanFS | MinIO | Throughput Ratio | CPU Ratio |
| :--- | :---: | :---: | :---: | :---: |
| **PUT 64 KiB** | `169.40 MiB/s` | `102.87 MiB/s` | **`1.65x`** | `0.42x` |
| **GET 64 KiB** | `1,356.71 MiB/s` | `475.86 MiB/s` | **`2.85x`** | `0.16x` |
| **Range GET 4 KiB** | `49.67 MiB/s` | `26.08 MiB/s` | **`1.90x`** | `0.16x` |
| **Mixed 64 KiB** | `732.21 MiB/s` | `283.02 MiB/s` | **`2.59x`** | `0.25x` |
| **PUT 1 MiB** | `186.26 MiB/s` | `166.61 MiB/s` | **`1.12x`** | - |
| **GET 1 MiB** | `6,156.61 MiB/s` | `2,636.54 MiB/s` | **`2.34x`** | `0.31x` |

- **Peak RSS (Linux 4-CPU, run `49258868849`):** `1,889.8 MiB` at default auto-budget; with `--memory-budget 256MiB`: `210.3 MiB` (`4 KiB` workload) / `295.5 MiB` (`1 MiB` workload), PUT file pages `8.7 MiB`.

### ARM64 Edge Footprint & 10,000,000-Object Boot

| Benchmark | Configuration | Measured Result | CI Run |
| :--- | :--- | :--- | :---: |
| **ARM64 Edge (`128MiB` budget)** | `ubuntu-24.04-arm`, `--memory-budget 128MiB` | `134.0 MiB` peak RSS; `18,950 ops/s` 4 KiB GET (P99 `11.56 ms`); `1,787 MiB/s` 1 MiB GET | `49258880117` |
| **ARM64 Edge (`256MiB` budget)** | `ubuntu-24.04-arm`, `--memory-budget 256MiB` | `208.7 MiB` peak RSS; `19,352 ops/s` 4 KiB GET (P99 `10.43 ms`); `2,092 MiB/s` 1 MiB GET | `49258880117` |
| **10M-Object Cold Boot (Linux)** | `10,000,000` objects, `41.6 GB` across 2 volumes | `253.2s` (`39,500 obj/s`), **`77.99 MiB` peak RSS**, `1,000/1,000` verified | `49258874408` |
| **10M-Object Replay (Windows)** | `10,000,000` objects, `41.6 GB` across 2 volumes | `247.5s` (`40,404 obj/s`), **`74.51 MiB` peak RSS**, `1,000/1,000` verified | `49258874408` |

Full benchmark methodology, interactive multi-store scaling explorer, and historical runs live in [`docs/benchmarks.md`](docs/benchmarks.md).

<details>
<summary><strong>Cold GET Warm-Page-Cache Reference (<code>measurements/2026-11-18-market-claims.md</code>, run <code>44312933524</code>)</strong></summary>

Measured on `LAPTOP-6RBIQUM5` (31.4 GB RAM, [`measurements/2026-11-18-market-claims.md`](measurements/2026-11-18-market-claims.md), run `44312933524`) with `--cold-set-mib 32` (`32 MiB` dataset) and `--memory-budget 16MiB` (6 MiB payload cache), so misses read from warm page cache (`>31.4 GB` cold disk reads: `not measured`). MinIO `warp` against AwanFS was `not measured` in run `44312933524`.

| Workload | AwanFS | MinIO | RustFS | Garage | SeaweedFS |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **64 KiB Cold GET (`16MiB` budget, >6 MiB cache, `32 MiB` dataset, warm page cache)** | 294.9 (281.9..298.9) MiB/s<br>4718.6 (4510.6..4782.1) ops/s | 285.9 (285.4..295.2) MiB/s<br>4573.9 (4566.2..4724.0) ops/s | 293.3 (292.5..299.8) MiB/s<br>4692.2 (4680.3..4796.5) ops/s | 86.7 (85.2..91.3) MiB/s<br>1387.3 (1363.1..1460.5) ops/s | 262.1 (252.3..266.8) MiB/s<br>4194.2 (4037.1..4269.0) ops/s |
| **1 MiB Cold GET (`16MiB` budget, >6 MiB cache, `32 MiB` dataset, warm page cache)** | 1404.6 (1370.9..1448.4) MiB/s | 1473.9 (1429.8..1486.3) MiB/s | 1473.2 (1434.7..1477.7) MiB/s | 815.7 (813.8..824.7) MiB/s | 731.8 (701.0..737.9) MiB/s |

</details>

---

## 30-Second Start

Install the SHA-256 verified release binary (`#668`):

```bash norun: downloads and installs release binary from GitHub
curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh
```

```powershell norun: downloads and installs release binary from GitHub
irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex
```

Or install from crates.io or build from source:

```bash norun: installs from crates.io or builds release binary (covered in quickstart.md)
cargo install awanfs
# or build from this checkout:
cargo build --locked --release --manifest-path server/Cargo.toml
```

`awanfs` listens on `127.0.0.1:9000` with `group` durability by default. Start the server and round-trip `hello.txt` in 4 commands:

### Linux (bash)

```bash norun: blocking foreground server command; run_doc_examples.py manages server lifetime
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./server/target/release/awanfs --port 9000 --data-dir ./s3-data
```

```bash run id=readme-quickstart-linux needs=server os=linux
export AWS_ACCESS_KEY_ID=s3admin AWS_SECRET_ACCESS_KEY=s3secret AWS_DEFAULT_REGION=us-east-1 && aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
printf 'hello awanfs\n' > hello.txt && aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```

### Windows (PowerShell)

```powershell norun: blocking foreground server command; run_doc_examples.py manages server lifetime
$env:AWANFS_ACCESS_KEY="s3admin"; $env:AWANFS_SECRET_KEY="s3secret"; .\server\target\release\awanfs.exe --port 9000 --data-dir .\s3-data
```

```powershell run id=readme-quickstart-windows needs=server os=windows
$env:AWS_ACCESS_KEY_ID="s3admin"; $env:AWS_SECRET_ACCESS_KEY="s3secret"; $env:AWS_DEFAULT_REGION="us-east-1"; aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
"hello awanfs" | Set-Content -NoNewline hello.txt; aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```

### 4-Drive JBOD & Hybrid SIMD Reed-Solomon EC

To run a 4-drive JBOD pool with hybrid SIMD Reed-Solomon erasure coding (`#27`), pass `--pool-dirs` (or repeatable `--data-dir`):

```bash norun: blocking foreground server command requiring four mounted directories
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret awanfs --port 9000 --pool-dirs /mnt/d1,/mnt/d2,/mnt/d3,/mnt/d4
```

---

## Reference Appendices

<details>
<summary><strong>Homebrew, Linux Packages, Containers, Helm, and Self-Update</strong></summary>

- **Installer flags:** `install.sh` accepts `--version vX.Y.Z`, `--prefix DIR`, `--gnu` (glibc instead of static musl), `--force`, and `--systemd` (installs systemd unit, `awanfs` user, and `/etc/awanfs/awanfs.env` with generated keys). `install.ps1` reads `AWANFS_VERSION`, `AWANFS_INSTALL_DIR`, and `AWANFS_INSTALL_FORCE=1`.
- **Homebrew (macOS Apple Silicon & Linux, `#658`):** stage the in-repo formula [`packaging/homebrew/awanfs.rb`](packaging/homebrew/awanfs.rb) into a local tap (`brew tap-new --no-git local/awanfs`) and install via `brew install --formula local/awanfs/awanfs`; includes `brew services` support ([quickstart](docs/quickstart.md#install-with-homebrew-macos-apple-silicon--linux), [service guide](docs/how-to/services.md#homebrew-service-macos--linux)).
- **Self-update:** `awanfs update [--check] [--version vX.Y.Z] [--force]` verifies SHA-256 (plus optional Ed25519 `AWANFS_UPDATE_PUBKEY` / `AWANFS_UPDATE_REQUIRE_SIG=1`, custom mirror `AWANFS_UPDATE_BASE_URL`, and custom CA bundle `AWANFS_UPDATE_CA_FILE`); see [`docs/operations.md`](docs/operations.md#self-update).
- **Debian / Ubuntu / Fedora packages (`.deb` / `.rpm`, `#655`):** installs `/usr/bin/awanfs`, systemd unit, `awanfs` user, `/var/lib/awanfs`, and commented `/etc/awanfs/awanfs.toml` (edit credentials before starting):

```bash norun: requires published .deb/.rpm packages, root, interactive editor, and systemd
sudo apt install ./awanfs_0.4.0_amd64.deb        # or ..._arm64.deb
sudo dnf install ./awanfs-0.4.0.x86_64.rpm       # or ...aarch64.rpm
sudoedit /etc/awanfs/awanfs.toml && sudo systemctl enable --now awanfs
```

- **Distroless container (`UID 10001`), Compose & Helm:** multi-arch image at `ghcr.io/iskandarnorazli/awanfs`; Prometheus + Grafana stack via `docker compose -f deploy/compose/docker-compose.yml up -d` ([`deploy/compose/README.md`](deploy/compose/README.md)); Kubernetes chart via `helm install awanfs deploy/helm/awanfs --set auth.existingSecret=awanfs-creds` ([`deploy/helm/awanfs`](deploy/helm/awanfs)).

</details>

<details>
<summary><strong>Documentation Index</strong> (guides, matrices, and design specs)</summary>

**Live website & book:** <https://iskandarnorazli.github.io/Awanfs/> ([book index](https://iskandarnorazli.github.io/Awanfs/docs/))

| Topic | Guide | Summary |
| :--- | :--- | :--- |
| **Get Started** | [`docs/quickstart.md`](docs/quickstart.md) | Source builds, 6 release targets with `.sha256` (`x86_64`/`aarch64` Linux gnu & musl, Windows, macOS), AWS CLI checks, and test suites. |
| **Clients & SDKs** | [`docs/clients.md`](docs/clients.md) | Recipes for `boto3`, Polars, DuckDB, JS, Go, Rust, `aws` CLI, `s5cmd`, and `rclone`. |
| **Configuration** | [`docs/configuration.md`](docs/configuration.md) | Flags, env vars, durability modes, TLS/mTLS, IAM policies ([`deploy/awanfs.example.toml`](deploy/awanfs.example.toml)), and memory budget. |
| **Operations** | [`docs/operations.md`](docs/operations.md) | Container image, systemd, native Windows Service, health/metrics/logging/OTLP, self-update, and SSE key rotation. |
| **ENOSPC Recovery** | [`docs/how-to/enospc-recovery.md`](docs/how-to/enospc-recovery.md) | Handling disk exhaustion, compaction reclaim, and recovery checks. |
| **S3 Compatibility** | [`docs/s3-compatibility.md`](docs/s3-compatibility.md) | S3 API matrix generated from `features.toml`, Ceph `s3-tests` counts ([`tests/s3tests/passing.txt`](tests/s3tests/passing.txt), [`tests/s3tests/CONFORMANCE_MAP.md`](tests/s3tests/CONFORMANCE_MAP.md)). |
| **Client & Ecosystem** | [`docs/client-compatibility.md`](docs/client-compatibility.md), [`docs/ecosystem-compatibility.md`](docs/ecosystem-compatibility.md) | Automated matrices across 10 S3 clients/SDKs (`109/110`), MinIO Mint (`522/656`), and 9 data/backup adapters (`9/9`). |
| **Migration** | [`docs/migrate-from-minio.md`](docs/migrate-from-minio.md), [`docs/migrate-from-s3-stores.md`](docs/migrate-from-s3-stores.md) | CI-verified S3 API migration guides from MinIO, Garage, SeaweedFS, and RustFS. |
| **Benchmarks** | [`docs/benchmarks.md`](docs/benchmarks.md) | Linux ratio vs MinIO, ARM64 edge footprint, 10M-object boot, and local benchmarking ([`benchmarks/README.md`](benchmarks/README.md)). |
| **Architecture & Specs** | [`ARCHITECTURE.md`](ARCHITECTURE.md), [`FORMAT.md`](FORMAT.md), [`CLUSTERING.md`](CLUSTERING.md), [`STATE_MACHINES.md`](STATE_MACHINES.md), [`VERIFICATION.md`](VERIFICATION.md), [`FEATURES.md`](FEATURES.md) | Numbered design decisions, on-disk formats, clustering spec, 29 pure FSMs, formal verification, and full feature index. |

</details>

<details>
<summary><strong>Settings & CLI Index</strong> (all flags, environment variables, subcommands, and admin endpoints)</summary>

Full defaults live in [`FEATURES.md#settings`](FEATURES.md#settings) and [`docs/configuration.md`](docs/configuration.md).

- **Network & TLS:** `--listen` (`AWANFS_LISTEN`), `-p`/`--port` (`S3_PORT`/`AWAN_S3_PORT`), `--cert` (`AWANFS_TLS_CERT`), `--key` (`AWANFS_TLS_KEY`), `--pq-tls` (`AWANFS_PQ_TLS`, prefer hybrid post-quantum TLS 1.3 `X25519MLKEM768` with classical fallback, `--features pq-tls`, `#900`), `--require-pq-tls` (`AWANFS_REQUIRE_PQ_TLS`, enforce TLS 1.3 `X25519MLKEM768` only and disable PSK resumption, `--features pq-tls`, `#900`), `--client-ca` (`AWANFS_CLIENT_CA`), `--client-cert optional|required` (`AWANFS_CLIENT_CERT`, mapped to IAM users by `client_cert_uri` SPIFFE SAN URI, `#360`), `--http-port`, `--admin-listen` (`AWANFS_ADMIN_LISTEN`: serves `/_awanfs/` only on a dedicated listener), `--website-listen` (`AWANFS_WEBSITE_LISTEN`: opt-in dedicated plain-HTTP listener serving public static websites from `?website` configs, `GET`/`HEAD` only, enforcing Public Access Block `restrict_public_buckets`, `#904`), `AWANFS_ADMIN_ALLOWED_HOSTS` (optional comma-separated DNS-rebinding allowlist for `/_awanfs/*` `Host`/`Origin` headers beyond loopback/IP/`localhost`), `--worker-threads` (`AWANFS_WORKER_THREADS`), `--max-connections` (`AWANFS_MAX_CONNECTIONS`), `--body-idle-timeout`.
- **Linux Sandbox:** `--sandbox` (`AWANFS_SANDBOX=1`) applies Landlock file rules and a seccomp denylist (`execve`, `ptrace`, `bpf`, `mount`, namespaces return `EPERM`) before worker threads start; requires `--data-dir`, is refused with `--otlp-endpoint`, and exits `2` rather than running unsandboxed when unsupported.
- **Auth, Policy & Encryption:** `AWANFS_ACCESS_KEY`, `AWANFS_SECRET_KEY`, `--config` (`AWANFS_CONFIG`), `--allow-anonymous` (`AWANFS_ALLOW_ANONYMOUS`), `--profile default|production` (`AWANFS_PROFILE`), `--default-bucket-ownership` (`AWANFS_DEFAULT_BUCKET_OWNERSHIP`), `--etag-mode md5|write-unique` (`AWANFS_ETAG_MODE`, `#898`), `--allow-ssec-over-http` (`AWANFS_ALLOW_SSEC_OVER_HTTP`), `--sse-master-key-file` (`AWANFS_SSE_MASTER_KEY_FILE`), `--sse-kms-keys-file` (`AWANFS_SSE_KMS_KEYS_FILE`), `--sse-kms-provider` (`AWANFS_SSE_KMS_PROVIDER`), `--sse-kms-endpoint` (`AWANFS_SSE_KMS_ENDPOINT`), `--sse-kms-tls-ca` (`AWANFS_SSE_KMS_TLS_CA`), `--sse-kms-tls-cert` (`AWANFS_SSE_KMS_TLS_CERT`), `--sse-kms-tls-key` (`AWANFS_SSE_KMS_TLS_KEY`), `--sse-kms-tls-server-name` (`AWANFS_SSE_KMS_TLS_SERVER_NAME`), `--sse-kms-unix-allow-group` (`AWANFS_SSE_KMS_UNIX_ALLOW_GROUP`), `--sse-kms-kmip-cipher` (`AWANFS_SSE_KMS_KMIP_CIPHER`), `--sse-kms-timeout` (`AWANFS_SSE_KMS_TIMEOUT`), `--sse-kms-max-concurrency` (`AWANFS_SSE_KMS_MAX_CONCURRENCY`), `--sse-kms-cache-ttl` (`AWANFS_SSE_KMS_CACHE_TTL`), `--sse-kms-cache-max-entries` (`AWANFS_SSE_KMS_CACHE_MAX_ENTRIES`), `--sse-kms-allow-local-file-in-production` (`AWANFS_SSE_KMS_ALLOW_LOCAL_FILE_IN_PRODUCTION`), `--worm-notary-key` (`AWANFS_WORM_NOTARY_KEY`, detached hybrid Ed25519 + ML-DSA-65 WORM Object-Lock notary receipts, `--features worm-notary`, `#900`).
- **Storage, Durability & Memory:** `-d`/`--data-dir` (repeatable for multi-drive pools), `--pool-dirs` (`AWANFS_POOL_DIRS`: JBOD volume pool + hybrid SIMD Reed-Solomon EC, `#27`), `--durability group|fast|strict` (`AWANFS_DURABILITY`; overridable per bucket via `x-awanfs-durability` or `?durability`, `#359`), `--verify-payloads-at-boot` (`AWANFS_VERIFY_PAYLOADS_AT_BOOT`), `--compaction-rate` (`AWANFS_COMPACTION_RATE_MB`), `--auto-compaction` (`AWANFS_AUTO_COMPACTION`), `--reclaim-within <30d|12h|15m|90s>` (`AWANFS_RECLAIM_WITHIN`), `--scrub-mib-per-sec` (`AWANFS_SCRUB_MIB_PER_SEC`), `--memory-budget` (`AWANFS_MEMORY_BUDGET`), `--sendfile-min <size|off>` (`AWAN_SENDFILE_MIN`: Linux-only opt-in `> 4 MiB` zero-copy `sendfile(2)` threshold for unencrypted plain-HTTP/1.1 Full GETs, default `off` to preserve Decision 46 read-CRC; Range GETs `> 4 MiB` use `sendfile(2)` by default on Linux, `#767`), `--region` (`AWANFS_REGION`), `--allow-small-parts`, `--lifecycle-day-seconds`.
- **Multi-node Clustering (`--features cluster`, `#897`):** `--cluster` (`AWANFS_CLUSTER`), `--cluster-node-id` (`AWANFS_CLUSTER_NODE_ID`), `--cluster-listen` (`AWANFS_CLUSTER_LISTEN`), `--cluster-advertise` (`AWANFS_CLUSTER_ADVERTISE`), `--cluster-peers` (`AWANFS_CLUSTER_PEERS`), `--cluster-rack` (`AWANFS_CLUSTER_RACK`), `--cluster-partitions` (`AWANFS_CLUSTER_PARTITIONS`), `--cluster-replication-factor` (`AWANFS_CLUSTER_REPLICATION_FACTOR`), `--cluster-lease-ms` (`AWANFS_CLUSTER_LEASE_MS`), `--cluster-tls-cert` (`AWANFS_CLUSTER_TLS_CERT`), `--cluster-tls-key` (`AWANFS_CLUSTER_TLS_KEY`), `--cluster-tls-ca` (`AWANFS_CLUSTER_TLS_CA`), `--cluster-tls-spiffe-id` (`AWANFS_CLUSTER_TLS_SPIFFE_ID`), `--cluster-auth-token-file` (`AWANFS_CLUSTER_AUTH_TOKEN_FILE`), `--cluster-allow-insecure-loopback` (`AWANFS_CLUSTER_ALLOW_INSECURE_LOOPBACK`), `AWANFS_CLUSTER_RLOG_SEG_BYTES`, `AWANFS_CLUSTER_RLOG_MAX_SEGMENTS`.
- **Observability & Admin Endpoints:** `/_awanfs/health/live`, `/_awanfs/health/ready`, `/_awanfs/metrics`, `/_awanfs/scrub`, `/_awanfs/notary/pubkey` ([`docs/admin-openapi.yaml`](docs/admin-openapi.yaml)); `--otlp-endpoint` (`OTEL_EXPORTER_OTLP_ENDPOINT`), `--event-sink` (`AWANFS_EVENT_SINK`: external EventBus commit-event sink over `file://`/`file:`, signed `http(s)://` NDJSON webhook, or mTLS `syslog+tls://` RFC 5424, `#870`), `--event-sink-hmac-secret` (`AWANFS_EVENT_SINK_HMAC_SECRET`), `--event-sink-ca` (`AWANFS_EVENT_SINK_CA`), `--event-sink-cert` (`AWANFS_EVENT_SINK_CERT`), `--event-sink-key` (`AWANFS_EVENT_SINK_KEY`), `--event-sink-queue-size` (`AWANFS_EVENT_SINK_QUEUE_SIZE`), `--security-audit-sink` (`AWANFS_SECURITY_AUDIT_SINK`: real-time security & compliance audit sink over `file://`/`ndjson+file://`, signed `http(s)://` NDJSON webhook, or mTLS `syslog+tls://` RFC 5424, `#901`), `--security-audit-strict` (`AWANFS_SECURITY_AUDIT_STRICT`), `--security-audit-queue-capacity` (`AWANFS_SECURITY_AUDIT_QUEUE_CAPACITY`), `--security-audit-webhook-secret-file` (`AWANFS_SECURITY_AUDIT_WEBHOOK_SECRET_FILE`), `--security-audit-tls-ca-file` (`AWANFS_SECURITY_AUDIT_TLS_CA_FILE`), `--security-audit-tls-cert-file` (`AWANFS_SECURITY_AUDIT_TLS_CERT_FILE`), `--security-audit-tls-key-file` (`AWANFS_SECURITY_AUDIT_TLS_KEY_FILE`), `--access-log` (`AWANFS_ACCESS_LOG`), `AWANFS_LOG`, `--per-bucket-metrics` (`AWANFS_PER_BUCKET_METRICS`).
- **CLI Subcommands:** `awanfs init-config [--profile production]`, `awanfs check-config --config awanfs.toml [--profile production] [flags...]`, `awanfs status [--url <URL>] [--json]`, `awanfs inspect-volume <data-dir> [--json]` (strictly read-only while stopped), `awanfs notary-keygen --out-private <PATH> --out-public <PATH> [--force]`, `awanfs verify-receipt --receipt <FILE> --pubkey <FILE> [options] [--json]`, `awanfs update [--check] [--version <vX.Y.Z>] [--force]`, and on Windows `awanfs service install|uninstall|start|stop|status`, plus `-V`/`--version` and `-h`/`--help`.

</details>

---

## Maintainer & License

- **Creator and maintainer:** Iskandar Norazli ([@iskandarnorazli](https://github.com/iskandarnorazli))
- **License:** Apache License 2.0 ([`LICENSE`](LICENSE), [`NOTICE`](NOTICE)). Security policy: [`SECURITY.md`](SECURITY.md). Contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md).
