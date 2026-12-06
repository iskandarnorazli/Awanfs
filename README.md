<p align="center">
  <a href="https://iskandarnorazli.github.io/Awanfs/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark.svg">
      <img src="docs/assets/banner-light.svg" alt="AwanFS — Pure-Rust S3-Compatible Object Storage Daemon" width="100%">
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
  <a href="tests/s3tests/passing.txt"><img src="https://img.shields.io/badge/Ceph_s3--tests-683_passing-10b981?style=flat" alt="683 Ceph s3-tests"></a>
  <a href="SECURITY.md"><img src="https://img.shields.io/badge/Security-Hardened_%26_Sandboxed-f97316?style=flat" alt="Security"></a>
</p>

<p align="center">
  <a href="https://iskandarnorazli.github.io/Awanfs/">Website</a> ·
  <a href="docs/quickstart.md">Quickstart</a> ·
  <a href="docs/benchmarks.md">Benchmarks</a> ·
  <a href="docs/s3-compatibility.md">S3 Compatibility</a> ·
  <a href="ARCHITECTURE.md">Architecture</a> ·
  <a href="docs/operations.md">Operations</a>
</p>

---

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
- **16-core laptop Cold GET (`warm page cache`, 3-run spread):** measured on `LAPTOP-6RBIQUM5` (31.4 GB RAM, [`measurements/2026-11-18-market-claims.md`](measurements/2026-11-18-market-claims.md), run `44312933524`) with `--cold-set-mib 32` (`32 MiB` dataset) and `--memory-budget 16MiB` (6 MiB payload cache), so misses read from warm page cache (`>31.4 GB` cold disk reads: `not measured`). MinIO `warp` against AwanFS was `not measured` in run `44312933524` (pending rerun after #260). Full tables and unmeasured items are in [`docs/benchmarks.md`](docs/benchmarks.md).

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

## Status (2026-12-03): not production-ready yet

Read this before you run it anywhere that matters. Plan of record: the Phase 1-4 milestones and [`ROADMAP_AND_DEPENDENCIES.md`](ROADMAP_AND_DEPENDENCIES.md); decisions in [`ARCHITECTURE.md`](ARCHITECTURE.md#0-decisions-2026-11-12); on-disk format in [`FORMAT.md`](FORMAT.md). Split from `awan-lang/awan-storage` on 2026-11-12, with its git history (older measurement files keep pre-split `benchmarks/s3_warp/` commands).

- **Implemented core:** SigV4 root and TOML IAM policy users (`--config`, #53), `group`/`fast`/`strict` durability (#29), 32 GiB rolling volumes with background compaction (#14, #37), streaming PUT/GET above 4 MiB (#36, #155), bucket versioning (#31), Object Lock (#120), Lifecycle (#118), per-bucket `zstd` compression (#51), SigV4 POST object ([`server/tests/post_object_suite_test.rs`](server/tests/post_object_suite_test.rs), [`tests/s3tests/PORTED.md`](tests/s3tests/PORTED.md)), bucket policies, ACLs, Object Ownership Controls, and Public Access Block (#122, #151). Bucket logging (`PutBucketLogging`, `GetBucketLogging`, #153) stores and checks the setting, including the target bucket's policy for the `logging.s3.amazonaws.com` service, but this version writes no access-log objects yet.
- **Conformance:** 683 ceph s3-tests listed in [`tests/s3tests/passing.txt`](tests/s3tests/passing.txt) must keep passing on server PRs (`grep -vcE '^\s*(#|$)' tests/s3tests/passing.txt`, 2026-12-03); nightly runs track the rest (#123, [`CONFORMANCE_DESIGN.md`](CONFORMANCE_DESIGN.md), [`tests/s3tests/CONFORMANCE_MAP.md`](tests/s3tests/CONFORMANCE_MAP.md)).
- **Not yet:** replication and erasure coding across nodes (remaining items in #123's area issues).

## 30-Second Start

Install the release binary for your machine, checked against its `.sha256` (#668):

```bash
curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh
```

```powershell
irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex
```

`install.sh` takes `--version vX.Y.Z`, `--prefix DIR`, `--gnu` (Linux, glibc instead of the static musl build), `--force` and `--systemd` (Linux, as root: the unit, the `awanfs` user and `/etc/awanfs/awanfs.env` with new keys); `install.ps1` reads `AWANFS_VERSION`, `AWANFS_INSTALL_DIR` and `AWANFS_INSTALL_FORCE=1`. No release is published yet: until the first one, install from crates.io (`cargo install awanfs`, once published) or build from source:

```bash
cargo install awanfs
# or build from this checkout:
cargo build --locked --release --manifest-path server/Cargo.toml
```

Listens on `127.0.0.1:9000` with `group` durability by default. Once built, start the server and round-trip `hello.txt` in `4` commands:

### Linux (bash)

```bash
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./server/target/release/awanfs --port 9000 --data-dir ./s3-data
```

```bash
export AWS_ACCESS_KEY_ID=s3admin AWS_SECRET_ACCESS_KEY=s3secret AWS_DEFAULT_REGION=us-east-1 && aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```

### Windows (PowerShell)

```powershell
$env:AWANFS_ACCESS_KEY="s3admin"; $env:AWANFS_SECRET_KEY="s3secret"; .\server\target\release\awanfs.exe --port 9000 --data-dir .\s3-data
```

```powershell
$env:AWS_ACCESS_KEY_ID="s3admin"; $env:AWS_SECRET_ACCESS_KEY="s3secret"; $env:AWS_DEFAULT_REGION="us-east-1"; aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```

### Linux Packages (`.deb` / `.rpm`)

Debian, Ubuntu and Fedora packages (from a release's assets; #655) install `/usr/bin/awanfs`, the systemd unit, an `awanfs` user, `/var/lib/awanfs` and a commented `/etc/awanfs/awanfs.toml`. Replace that config's example users and secrets before you start the service; it is not started for you:

```bash
sudo apt install ./awanfs_0.1.0_amd64.deb        # or ..._arm64.deb
sudo dnf install ./awanfs-0.1.0.x86_64.rpm       # or ...aarch64.rpm
sudoedit /etc/awanfs/awanfs.toml && sudo systemctl enable --now awanfs
```

See [`docs/quickstart.md`](docs/quickstart.md) for Windows PowerShell commands, `aws` CLI verification, and the test suite.

## Documentation

Rendered website and docs: <https://iskandarnorazli.github.io/Awanfs/> (documentation book at <https://iskandarnorazli.github.io/Awanfs/docs/>).

- [`docs/quickstart.md`](docs/quickstart.md): building from source, release binaries, AWS CLI verification, supported operations, and test suites. Each release has six binaries, each with a `.sha256`: `x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl` (static), `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl` (static) and `aarch64-apple-darwin` (#651).
- [`PACKAGING.md`](PACKAGING.md): for distribution packagers, the vendored source tarball each release publishes (`awanfs-<version>-src.tar.gz`, builds offline), what the binary needs at run time, and the systemd unit.
- [`docs/configuration.md`](docs/configuration.md): flags, environment variables, durability modes, TLS, IAM policies ([`deploy/awanfs.example.toml`](deploy/awanfs.example.toml)), and memory budget.
- [`docs/operations.md`](docs/operations.md): Docker and systemd (multi-arch container image `ghcr.io/iskandarnorazli/awanfs` for `linux/amd64` and `linux/arm64`), shutdown, health/metrics/logging/OTLP traces, SSE key rotation, and storage modules.
- [`docs/benchmarks.md`](docs/benchmarks.md): nightly MinIO ratio, edge footprint, 16-core comparison, and running benchmarks locally ([`benchmarks/README.md`](benchmarks/README.md)).
- [`docs/s3-compatibility.md`](docs/s3-compatibility.md): every S3 operation and behaviour with its status (supported, partial and what is missing, not supported, out of scope with its decision), its ceph tests and the release that added it; generated from `features.toml`.
- [`docs/clients.md`](docs/clients.md): `boto3`, Polars, DuckDB, JS, Go, Rust, `aws` CLI, `s5cmd`, and `rclone` migration.
- [`FEATURES.md`](FEATURES.md), [`API_SPECIFICATION.md`](API_SPECIFICATION.md), and [`TUTORIAL_AND_MIGRATION_GUIDE.md`](TUTORIAL_AND_MIGRATION_GUIDE.md).

## Settings Index

Full table and defaults live in [`FEATURES.md#settings`](FEATURES.md#settings) and [`docs/configuration.md`](docs/configuration.md). Every operator flag and environment variable read by `awanfs`:

- **Network & TLS:** `--listen` (`AWANFS_LISTEN`), `--cert` (`AWANFS_TLS_CERT`), `--key` (`AWANFS_TLS_KEY`), `--client-ca` (`AWANFS_CLIENT_CA`) and `--client-cert optional|required` (`AWANFS_CLIENT_CERT`) for client certificates mapped to users by `client_cert_uri`, `--http-port`, `--admin-listen` (`AWANFS_ADMIN_LISTEN`: health, metrics and scrub on their own plain-HTTP address, off the S3 ports), `--worker-threads` (`AWANFS_WORKER_THREADS`), `--max-connections` (`AWANFS_MAX_CONNECTIONS`), `--body-idle-timeout`.
- **Sandbox (Linux):** `--sandbox` (`AWANFS_SANDBOX=1`) applies Landlock file rules and a seccomp denylist before any thread starts: the data directory is read-write, the directories of `--config`, `--cert`, `--key`, `--client-ca` and the SSE key files are read-only, `/proc/meminfo` and `/sys/fs/cgroup` are readable, the `--access-log` directory may append; everything else is refused, and `execve`, `ptrace`, `bpf`, `mount` and the namespace calls fail with `EPERM`. It needs `--data-dir`, is refused with `--otlp-endpoint` (name resolution reads `/etc`), and the server exits 2 rather than run unsandboxed on a kernel without Landlock or off Linux.
- **Auth, Policy & Encryption:** `AWANFS_ACCESS_KEY`, `AWANFS_SECRET_KEY`, `--config` (`AWANFS_CONFIG`), `--allow-anonymous` (`AWANFS_ALLOW_ANONYMOUS`), `--profile` (`AWANFS_PROFILE`), `--default-bucket-ownership` (`AWANFS_DEFAULT_BUCKET_OWNERSHIP`), `--allow-ssec-over-http` (`AWANFS_ALLOW_SSEC_OVER_HTTP`), `--sse-master-key-file` (`AWANFS_SSE_MASTER_KEY_FILE`), `--sse-kms-keys-file` (`AWANFS_SSE_KMS_KEYS_FILE`).
- **Durability, Storage & Memory:** `--durability` (`AWANFS_DURABILITY`), `--verify-payloads-at-boot` (`AWANFS_VERIFY_PAYLOADS_AT_BOOT`), `--compaction-rate` (`AWANFS_COMPACTION_RATE_MB`), `--auto-compaction` (`AWANFS_AUTO_COMPACTION`), `--reclaim-within <30d|12h|15m|90s>` (`AWANFS_RECLAIM_WITHIN`: deleted and overwritten bytes leave the volume files within the duration plus one compaction pass, for erasure requests; dead bytes found at a restart count as due, so the first pass after a restart compacts them; key names in tombstones go with the tombstone's own volume), `--scrub-mib-per-sec` (`AWANFS_SCRUB_MIB_PER_SEC`), `--memory-budget` (`AWANFS_MEMORY_BUDGET`), `--region` (`AWANFS_REGION`), `--allow-small-parts`, `--lifecycle-day-seconds`.
- **Metrics stack:** `docker compose -f deploy/compose/docker-compose.yml up -d` starts AwanFS with Prometheus and Grafana, the dashboard and alert rules loaded ([`deploy/compose/README.md`](deploy/compose/README.md)). Kubernetes single-node chart: `helm install awanfs deploy/helm/awanfs` ([`deploy/helm/awanfs`](deploy/helm/awanfs)).
- **Admin endpoints:** `/_awanfs/health/live`, `/_awanfs/health/ready`, `/_awanfs/metrics`, `/_awanfs/scrub`, described in [`docs/admin-openapi.yaml`](docs/admin-openapi.yaml).
- **Observability & CLI:** `--otlp-endpoint` (`OTEL_EXPORTER_OTLP_ENDPOINT`), `--access-log` (`AWANFS_ACCESS_LOG`), `AWANFS_LOG`, `--per-bucket-metrics` (`AWANFS_PER_BUCKET_METRICS`), `--help` (`-h`), `--version` (`-V`: `awanfs <version> (<commit>, format <n>, <target>)`; the same facts are the first startup line and the `awanfs_build_info` metric), `awanfs status [--url <URL>] [--json]` (one-screen summary from `/_awanfs/` endpoints; exits 0 ready, 1 not ready, 2 unreachable), `awanfs inspect-volume <data-dir> [--json]` (strictly read-only volume and journal inspection when the server is stopped; refuses while `.awanfs.lock` is held), and on Windows `awanfs service install|uninstall|start|stop|status` (native Windows Service Control Manager integration running as `NT SERVICE\awanfs` with boot auto-start, failure restart recovery, and graceful shutdown; see [`docs/operations.md`](docs/operations.md#windows-service)).

## License

Apache License 2.0: see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). Security reports: [`SECURITY.md`](SECURITY.md). Contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md).
