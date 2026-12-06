# Changelog

Every release of AwanFS and what changed in it, newest first, in the shape of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow
[Semantic Versioning](https://semver.org/): before 1.0, the minor number goes up for a change
you must act on (a new stored-format version, a removed or renamed flag, a changed default,
an S3 answer that changes for the same request), the patch number for everything else.

A pull request that changes what a user sees adds its line under `[Unreleased]`, naming its
issue, or carries the `no-changelog` label (`scripts/check_changelog.py` checks it, #650).
A release's date is the day its tag is pushed.

## [Unreleased]

### Added
- MinIO migration guide (`docs/migrate-from-minio.md`) and CI verification (`scripts/verify_minio_migration.sh`, `.github/workflows/minio-migration.yml`) mirroring a pinned MinIO bucket into AwanFS and verifying objects, metadata, tags, SSE-S3, bucket policy, lifecycle, and versioning (#665).
- `awanfs status [--url <URL>] [--json]` (exits 0 ready, 1 not ready, 2 unreachable) and `awanfs inspect-volume <data-dir> [--json]` (strictly read-only volume and journal summary, refusing when `<data-dir>/.awanfs.lock` is held), plus the `awanfs_uptime_seconds` metric (#660).
- ElysiaJS-inspired standalone landing page (`site/index.html`) on GitHub Pages, polished light/dark mdBook theme (`docs/theme/custom.css`), SVG benchmark/architecture visuals in `README.md` and `docs/benchmarks.md`, and live HTML/link fixes (#623).
- crates.io package metadata (`include` list keeping the `.crate` archive compact) and Trusted Publishing job (`crates` via OIDC in `release.yml`) for `cargo install awanfs` (#675).
- Single-node Helm chart (`deploy/helm/awanfs/`) running as a hardened UID 10001 StatefulSet with PVC storage, `/_awanfs/health/{live,ready}` probes, Secret credentials/TLS, and optional Prometheus `ServiceMonitor` (#657).
- Multi-arch container image (`linux/amd64` and `linux/arm64` manifest list on `ghcr.io`), natively built and smoke-tested on both architectures before publishing (#654).
- `install.sh` (Linux, macOS) and `install.ps1` (Windows): install the release binary for the
  machine, checked against its `.sha256`; `--systemd` sets up the service on Linux (#668).
- `.deb` and `.rpm` packages for amd64 and arm64: the binary, the systemd unit, an `awanfs`
  user and a config kept across upgrades (#655).
- Linux ARM64 release binaries, `aarch64-unknown-linux-gnu` and a static
  `aarch64-unknown-linux-musl`, built and run on ARM64 (#651).
- A source tarball with every Rust dependency vendored, `awanfs-<version>-src.tar.gz`, that
  builds offline, and `PACKAGING.md` for distribution packagers (#671).
- `docs/s3-compatibility.md`: every S3 operation and behaviour with its status, ceph
  results and release, generated from `features.toml` (#667).
- Release numbers and this changelog: a PR check for changelog lines, a workflow that
  prepares a release PR, and a release check that the tag, `server/Cargo.toml` and this file
  agree (#650).
- `deploy/compose/`: AwanFS with Prometheus and Grafana in one `docker compose up`, the
  dashboard and alert rules provisioned (#656).
- Linux `--sandbox` (`AWANFS_SANDBOX`): Landlock filesystem restriction and seccomp syscall
  denylist applied before the runtime starts (#632).
- Container image uses `gcr.io/distroless/cc-debian12` (UID 10001, no shell or package
  manager) and passes smoke tests under `--read-only --cap-drop=ALL` (#630).

## [0.1.0]

The first numbered release. Stored format version 3 (`FORMAT.md`); there is no older
numbered release to upgrade from.

### Added
- S3 API over HTTP/1.1 and HTTP/2: buckets, objects, ranges, multi-object delete, CopyObject,
  listing (V1, V2, paginated ListBuckets), versioning with delete markers, multipart uploads,
  conditional requests, object metadata and response overrides, tagging, CORS, lifecycle
  expiration, Object Lock with retention and legal hold, checksums (CRC32, CRC32C, CRC64NVME,
  SHA-1, SHA-256), GetObjectAttributes, browser POST uploads (#111-#120, #140, #152).
- Server-side encryption: SSE-C, SSE-S3 with a master key file and key rotation, SSE-KMS
  with a local keys file, bucket default encryption (#121, #598).
- Access control: SigV4 header, query and streaming (aws-chunked) authentication, IAM users
  with identity policies from `--config`, bucket policies, policy status, Public Access Block,
  ACLs and Object Ownership, anonymous access and presigned URLs (#35, #53, #122).
- Bucket logging: the setting is stored and its target-bucket policy checked; no log objects
  are delivered yet (#153).
- Storage: append-only needle volumes with a journal, crash recovery on restart, group
  commit, `--durability group|fast|strict`, compaction with automatic triggering and a rate
  limit, `--reclaim-within` to bound how long deleted bytes stay on disk, per-bucket zstd
  compression, background scrub (#14, #29, #50, #51, #155, #361).
- Operations: native TLS with certificate reload, `--admin-listen` for the health, metrics
  and scrub endpoints, Prometheus metrics with a Grafana dashboard and alert rules, a JSON
  request log, an S3 access log, OpenTelemetry trace export, a memory budget with admission
  control, `--profile production`, a systemd unit, a container image, and `awanfs --version`
  with an `awanfs_build_info` metric (#30, #41-#46, #127, #358, #631, #649).
- Project: the admin endpoints described in `docs/admin-openapi.yaml` (#661), issue forms
  and a contributor guide (#672), an OpenSSF Scorecard run with its badge (#662).

### Security
- Secret keys are wiped from memory when dropped, kept out of debug output, and the SSE
  master key file is refused when others can read it (#501, #602, #642).
