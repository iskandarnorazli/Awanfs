<p align="center">
  <a href="https://iskandarnorazli.github.io/Awanfs/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark.svg">
      <img src="docs/assets/banner-light.svg" alt="AwanFS - Pure-Rust S3-Compatible Object Storage Daemon" width="100%">
    </picture>
  </a>
</p>

<p align="center">
  <strong>Pure-Rust single-node S3-compatible object storage</strong> with 4096-byte WORM needle volumes, a 64-byte columnar <code>ObjectMeta</code> index, and group-commit fsync durability.
</p>

<p align="center">
  <a href="https://github.com/iskandarnorazli/Awanfs/actions/workflows/ci.yml"><img src="https://github.com/iskandarnorazli/Awanfs/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://iskandarnorazli.github.io/Awanfs/"><img src="https://img.shields.io/badge/Website-AwanFS_Docs-0ea5e9?style=flat" alt="Website & Docs"></a>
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

---

## Single-Node Maturity & Compatibility

AwanFS targets **single-node S3 deployments** (Phases 1-3 storage and operations core, Phase 5 packaging and DX, plus single-node multi-drive JBOD volume pools with hybrid Reed-Solomon erasure coding via `--pool-dirs`, `#27`). Multi-node clustering and cross-node replication are tracked under **Phase 4** ([`ROADMAP_AND_DEPENDENCIES.md`](ROADMAP_AND_DEPENDENCIES.md), `#799`) and gated behind the non-default `cluster` Cargo feature until wired into `main.rs`.

| Area | Status Today | Details |
| :--- | :--- | :--- |
| **Storage & Durability** | Single-node & multi-drive JBOD/EC implemented | 4096-byte sector-aligned format-3 WORM needle volumes (`32 GiB` rollover, auto-compaction, `--reclaim-within`, background scrub), `--pool-dirs` multi-drive JBOD pools with hybrid Reed-Solomon erasure coding (`#27`), 64-byte columnar `ObjectMeta` index with leveled spill segments, global and per-bucket `--durability group\|fast\|strict` (`group` default, `#359`), and forward wall-clock jump freeze (`#800`). |
| **S3 API Conformance** | `688` Ceph `s3-tests` passing on PRs | [`docs/s3-compatibility.md`](docs/s3-compatibility.md) tracks 54 features from `features.toml` (`39` supported, `4` partial, `1` not supported, `10` out of scope), including static website hosting (`#801`), buffered bucket server access log delivery (`#802`), Object Lock, lifecycle, SSE-S3/KMS/C, ACLs/ownership, policies, and multipart uploads; [`tests/s3tests/passing.txt`](tests/s3tests/passing.txt), [`tests/s3tests/CONFORMANCE_MAP.md`](tests/s3tests/CONFORMANCE_MAP.md), [`CONFORMANCE_DESIGN.md`](CONFORMANCE_DESIGN.md). |
| **Clients & SDKs** | `109 / 110` matrix tasks passing | [`docs/client-compatibility.md`](docs/client-compatibility.md) verifies 10 clients/SDKs (`aws-cli`, `boto3`, `rclone`, `s3cmd`, `mc`, Go, JS, Java, .NET, Rust; `s3cmd` presigned SigV2 out of scope) plus MinIO Mint (`522 / 656` passing); [`docs/ecosystem-compatibility.md`](docs/ecosystem-compatibility.md) covers 9 data/backup adapters (`9 / 9`). |
| **Security & Operations** | Hardened single-node runtime | SigV4 header/query/`aws-chunked` auth, TOML IAM policies (`--config`, `#53`), TLS/mTLS + SPIFFE IAM (`#360`), SSE-S3/KMS (with multi-key rotation & live hot-reload)/C, Linux `--sandbox` (Landlock + seccomp), Distroless UID `10001` container, native Windows Service, Prometheus/Grafana, and OTLP traces. |
| **Migration** | CI-verified over S3 API | [`docs/migrate-from-minio.md`](docs/migrate-from-minio.md) and [`docs/migrate-from-s3-stores.md`](docs/migrate-from-s3-stores.md) (Garage, SeaweedFS, RustFS). |
| **Multi-Node Clustering (Phase 4)** | Feature-gated / planned (`#799`) | Single-node multi-drive JBOD and hybrid Reed-Solomon erasure coding (`--pool-dirs`, `#27`) are live; cross-node Raft replication and failover routing (`#799`) are gated behind `--features cluster` pending end-to-end `main.rs` wiring. |

## Measured Benchmarks

Both AwanFS (`group` durability, default) and MinIO sync every PUT before returning HTTP 200 on the 4-CPU Linux ratio check ([`measurements/ratio_2026-11-13.md`](measurements/ratio_2026-11-13.md), run `43400978818`), and ARM64 edge footprint runs with `--memory-budget` `128MiB`/`256MiB` at 64 connections ([`measurements/2026-11-27-edge-footprint.md`](measurements/2026-11-27-edge-footprint.md), run `45902220481`).

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/bench-throughput-dark.svg">
    <img src="docs/assets/bench-throughput-light.svg" alt="AwanFS vs MinIO Throughput Ratio Chart" width="100%">
  </picture>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/bench-memory-dark.svg">
    <img src="docs/assets/bench-memory-light.svg" alt="AwanFS vs MinIO Peak RSS Memory Footprint Chart" width="100%">
  </picture>
</p>

- **ARM edge footprint (`128 MiB` and `256 MiB` budgets):** `4 KiB` PUT/GET at 64 connections measured `52.1` to `53.8 MiB` peak RSS (`10,070` to `10,609` PUT ops/s, `14,079` to `14,109` GET ops/s) in [`measurements/2026-11-27-edge-footprint.md`](measurements/2026-11-27-edge-footprint.md) (run `45902220481`).
- **4-CPU Linux ratio to MinIO (both syncing every PUT):** `1.08x` to `3.15x` throughput across 64 KiB and 1 MiB workloads in [`measurements/ratio_2026-11-13.md`](measurements/ratio_2026-11-13.md) (run `43400978818`).
- **16-core laptop Cold GET (`warm page cache`, 3-run spread):** measured on `LAPTOP-6RBIQUM5` (31.4 GB RAM, [`measurements/2026-11-18-market-claims.md`](measurements/2026-11-18-market-claims.md), run `44312933524`) with `--cold-set-mib 32` (`32 MiB` dataset) and `--memory-budget 16MiB` (6 MiB payload cache), so misses read from warm page cache (`>31.4 GB` cold disk reads: `not measured`). MinIO `warp` against AwanFS was `not measured` in run `44312933524` (pending rerun after #260). Full tables and unmeasured items are in [`docs/benchmarks.md`](docs/benchmarks.md) (older pre-split reports keep `benchmarks/s3_warp/` commands).

| Workload (http client) | AwanFS `group` (default, durable) | AwanFS `strict` (per-write sync) | AwanFS `fast` (NO-SYNC) | MinIO (4-dir erasure) | RustFS (`1.0.5`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **64 KiB Cold GET (`16MiB` budget, >6 MiB cache, `32 MiB` dataset, warm page cache)** | 294.9 (281.9..298.9) MiB/s<br>4718.6 (4510.6..4782.1) ops/s | 285.9 (285.4..295.2) MiB/s<br>4573.9 (4566.2..4724.0) ops/s | 293.3 (292.5..299.8) MiB/s<br>4692.2 (4680.3..4796.5) ops/s | 86.7 (85.2..91.3) MiB/s<br>1387.3 (1363.1..1460.5) ops/s | 262.1 (252.3..266.8) MiB/s<br>4194.2 (4037.1..4269.0) ops/s |
| **1 MiB Cold GET (`16MiB` budget, >6 MiB cache, `32 MiB` dataset, warm page cache)** | 1404.6 (1370.9..1448.4) MiB/s | 1473.9 (1429.8..1486.3) MiB/s | 1473.2 (1434.7..1477.7) MiB/s | 815.7 (813.8..824.7) MiB/s | 731.8 (701.0..737.9) MiB/s |

## Architecture Overview

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <img src="docs/assets/architecture-light.svg" alt="AwanFS Storage and Request Pipeline Architecture" width="100%">
  </picture>
</p>

See [`ARCHITECTURE.md`](ARCHITECTURE.md#0-decisions-2026-11-12) for numbered design decisions, [`FORMAT.md`](FORMAT.md) for on-disk needle/journal layouts, [`STATE_MACHINES.md`](STATE_MACHINES.md) for pure transition functions, and [`VERIFICATION.md`](VERIFICATION.md) for TLA+ models and test suites.

## 30-Second Start

Install the release binary for your machine, checked against its `.sha256` (#668):

```bash norun: downloads and installs release binary from GitHub
curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh
```

```powershell norun: downloads and installs release binary from GitHub
irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex
```

`install.sh` takes `--version vX.Y.Z`, `--prefix DIR`, `--gnu` (Linux, glibc instead of the static musl build), `--force` and `--systemd` (Linux, as root: the unit, the `awanfs` user and `/etc/awanfs/awanfs.env` with new keys); `install.ps1` reads `AWANFS_VERSION`, `AWANFS_INSTALL_DIR` and `AWANFS_INSTALL_FORCE=1`. Standalone binaries can later check and install newer releases with `awanfs update [--check] [--version vX.Y.Z] [--force]` ([`docs/operations.md`](docs/operations.md#self-update)). Or install from crates.io or build from source:

```bash norun: installs from crates.io or builds release binary (covered in quickstart.md)
cargo install awanfs
# or build from this checkout:
cargo build --locked --release --manifest-path server/Cargo.toml
```

Listens on `127.0.0.1:9000` with `group` durability by default. Once built, start the server and round-trip `hello.txt` in `4` commands:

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

### Linux Packages (`.deb` / `.rpm`)

Debian, Ubuntu and Fedora packages (from a release's assets; #655) install `/usr/bin/awanfs`, the systemd unit, an `awanfs` user, `/var/lib/awanfs` and a commented `/etc/awanfs/awanfs.toml`. Replace that config's example users and secrets before you start the service; it is not started for you:

```bash norun: requires published .deb/.rpm packages, root, interactive editor, and systemd
sudo apt install ./awanfs_0.2.2_amd64.deb        # or ..._arm64.deb
sudo dnf install ./awanfs-0.2.2.x86_64.rpm       # or ...aarch64.rpm
sudoedit /etc/awanfs/awanfs.toml && sudo systemctl enable --now awanfs
```

See [`docs/quickstart.md`](docs/quickstart.md) for Windows PowerShell commands, `aws` CLI verification, and the test suite.

## Documentation

**Live website & documentation book:** <https://iskandarnorazli.github.io/Awanfs/> ([book index](https://iskandarnorazli.github.io/Awanfs/docs/))

| Topic | Guide | Summary |
| :--- | :--- | :--- |
| **Get Started** | [`docs/quickstart.md`](docs/quickstart.md) | Source builds, 6 release targets with `.sha256` (`x86_64`/`aarch64` Linux gnu & musl, Windows, macOS, `#651`), AWS CLI checks, and test suites. |
| **Clients & SDKs** | [`docs/clients.md`](docs/clients.md) | Recipes for `boto3`, Polars, DuckDB, JS, Go, Rust, `aws` CLI, `s5cmd`, and `rclone`. |
| **Configuration** | [`docs/configuration.md`](docs/configuration.md) | Flags, environment variables, durability modes, TLS, IAM policies ([`deploy/awanfs.example.toml`](deploy/awanfs.example.toml)), and memory budget. |
| **Operations** | [`docs/operations.md`](docs/operations.md) | Multi-arch container image (`ghcr.io/iskandarnorazli/awanfs`), systemd, Windows Service, health/metrics/logging/OTLP, and SSE key rotation. |
| **S3 Compatibility** | [`docs/s3-compatibility.md`](docs/s3-compatibility.md) | Feature-by-feature S3 API & server matrix generated from `features.toml` with Ceph test counts. |
| **Client & Ecosystem** | [`docs/client-compatibility.md`](docs/client-compatibility.md), [`docs/ecosystem-compatibility.md`](docs/ecosystem-compatibility.md) | Automated compatibility matrices across 10 S3 clients/SDKs, MinIO Mint, and 9 data/backup adapters. |
| **Migration** | [`docs/migrate-from-minio.md`](docs/migrate-from-minio.md), [`docs/migrate-from-s3-stores.md`](docs/migrate-from-s3-stores.md) | CI-verified migration guides from MinIO, Garage, SeaweedFS, and RustFS. |
| **Benchmarks** | [`docs/benchmarks.md`](docs/benchmarks.md) | Nightly MinIO ratio, ARM edge footprint, interactive multi-store scaling explorer, and local benchmarking ([`benchmarks/README.md`](benchmarks/README.md)). |
| **Packaging & Specs** | [`PACKAGING.md`](PACKAGING.md), [`FEATURES.md`](FEATURES.md), [`API_SPECIFICATION.md`](API_SPECIFICATION.md), [`TUTORIAL_AND_MIGRATION_GUIDE.md`](TUTORIAL_AND_MIGRATION_GUIDE.md) | Offline vendored tarball (`awanfs-<version>-src.tar.gz`), full feature/setting spec, and API reference. |

## Settings Index

Full table and defaults live in [`FEATURES.md#settings`](FEATURES.md#settings) and [`docs/configuration.md`](docs/configuration.md). Every operator flag and environment variable read by `awanfs`:

- **Network & TLS:** `--listen` (`AWANFS_LISTEN`), `--cert` (`AWANFS_TLS_CERT`), `--key` (`AWANFS_TLS_KEY`), `--client-ca` (`AWANFS_CLIENT_CA`) and `--client-cert optional|required` (`AWANFS_CLIENT_CERT`) for client certificates mapped to users by `client_cert_uri`, `--http-port`, `--admin-listen` (`AWANFS_ADMIN_LISTEN`: health, metrics and scrub on their own plain-HTTP address, off the S3 ports), `--worker-threads` (`AWANFS_WORKER_THREADS`), `--max-connections` (`AWANFS_MAX_CONNECTIONS`), `--body-idle-timeout`.
- **Sandbox (Linux):** `--sandbox` (`AWANFS_SANDBOX=1`) applies Landlock file rules and a seccomp denylist before any thread starts: the data directory is read-write, the directories of `--config`, `--cert`, `--key`, `--client-ca` and the SSE key files are read-only, `/proc/meminfo` and `/sys/fs/cgroup` are readable, the `--access-log` directory may append; everything else is refused, and `execve`, `ptrace`, `bpf`, `mount` and the namespace calls fail with `EPERM`. It needs `--data-dir`, is refused with `--otlp-endpoint` (name resolution reads `/etc`), and the server exits 2 rather than run unsandboxed on a kernel without Landlock or off Linux.
- **Auth, Policy & Encryption:** `AWANFS_ACCESS_KEY`, `AWANFS_SECRET_KEY`, `--config` (`AWANFS_CONFIG`), `--allow-anonymous` (`AWANFS_ALLOW_ANONYMOUS`), `--profile` (`AWANFS_PROFILE`), `--default-bucket-ownership` (`AWANFS_DEFAULT_BUCKET_OWNERSHIP`), `--allow-ssec-over-http` (`AWANFS_ALLOW_SSEC_OVER_HTTP`), `--sse-master-key-file` (`AWANFS_SSE_MASTER_KEY_FILE`), `--sse-kms-keys-file` (`AWANFS_SSE_KMS_KEYS_FILE`).
- **Durability, Storage & Memory:** `--pool-dirs` (`AWANFS_POOL_DIRS`, or repeatable `--data-dir` for a multi-drive JBOD volume pool with hybrid Reed-Solomon erasure coding), `--durability` (`AWANFS_DURABILITY`), `--verify-payloads-at-boot` (`AWANFS_VERIFY_PAYLOADS_AT_BOOT`), `--compaction-rate` (`AWANFS_COMPACTION_RATE_MB`), `--auto-compaction` (`AWANFS_AUTO_COMPACTION`), `--reclaim-within <30d|12h|15m|90s>` (`AWANFS_RECLAIM_WITHIN`: deleted and overwritten bytes leave the volume files within the duration plus one compaction pass, for erasure requests; dead bytes found at a restart count as due, so the first pass after a restart compacts them; key names in tombstones go with the tombstone's own volume), `--scrub-mib-per-sec` (`AWANFS_SCRUB_MIB_PER_SEC`), `--memory-budget` (`AWANFS_MEMORY_BUDGET`), `--region` (`AWANFS_REGION`), `--allow-small-parts`, `--lifecycle-day-seconds`.
- **Metrics stack:** `docker compose -f deploy/compose/docker-compose.yml up -d` starts AwanFS with Prometheus and Grafana, the dashboard and alert rules loaded ([`deploy/compose/README.md`](deploy/compose/README.md)). Kubernetes single-node chart: `helm install awanfs deploy/helm/awanfs` ([`deploy/helm/awanfs`](deploy/helm/awanfs)).
- **Admin endpoints:** `/_awanfs/health/live`, `/_awanfs/health/ready`, `/_awanfs/metrics`, `/_awanfs/scrub`, described in [`docs/admin-openapi.yaml`](docs/admin-openapi.yaml).
- **Observability & CLI:** `--otlp-endpoint` (`OTEL_EXPORTER_OTLP_ENDPOINT`), `--access-log` (`AWANFS_ACCESS_LOG`), `AWANFS_LOG`, `--per-bucket-metrics` (`AWANFS_PER_BUCKET_METRICS`), `--help` (`-h`), `--version` (`-V`: `awanfs <version> (<commit>, format <n>, <target>)`; the same facts are the first startup line and the `awanfs_build_info` metric), `awanfs status [--url <URL>] [--json]` (one-screen summary from `/_awanfs/` endpoints; exits 0 ready, 1 not ready, 2 unreachable), `awanfs inspect-volume <data-dir> [--json]` (strictly read-only volume and journal inspection when the server is stopped; refuses while `.awanfs.lock` is held), `awanfs update [--check] [--version <vX.Y.Z>] [--force]` (checksum-verified standalone binary self-update over HTTPS with `AWANFS_UPDATE_BASE_URL`, `AWANFS_UPDATE_CA_FILE`, and optional Ed25519 `AWANFS_UPDATE_PUBKEY` / fail-closed `AWANFS_UPDATE_REQUIRE_SIG`; see [`docs/operations.md`](docs/operations.md#self-update)), and on Windows `awanfs service install|uninstall|start|stop|status` (native Windows Service Control Manager integration running as `NT SERVICE\awanfs` with boot auto-start, failure restart recovery, and graceful shutdown; see [`docs/operations.md`](docs/operations.md#windows-service)).
- **Config subcommands:** `awanfs init-config [--profile production] > awanfs.toml` prints a starting config: one administrator whose keys come from the OS random source (a 32-byte secret, base64), and every setting at its default as comments. `awanfs check-config --config awanfs.toml [--profile production] [flags...]` reports every problem the server would refuse at startup (`error: <setting>: <reason>`), exits 0 when it would start and 2 when it would not, and opens no data directory and no port (#659).

## Contributors

- **Iskandar Norazli** ([@iskandarnorazli](https://github.com/iskandarnorazli)): creator and maintainer

## License

Apache License 2.0: see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). Security reports: [`SECURITY.md`](SECURITY.md). Contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md).
