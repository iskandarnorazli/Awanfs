# Quickstart, Operations Surface, and Testing

`awanfs` is a standalone, single-node S3-compatible object storage daemon in Rust ([`server/src/main.rs`](../server/src/main.rs)). It stores payloads in 4096-byte sector-aligned format-4 WORM needle volumes (growing on write up to `32 GiB`, rolled over automatically, read-compatible with format-1 through format-3), indexes hot rows in a 64-byte columnar `ObjectMeta` table with leveled [`SpillIndex`](../server/src/spill.rs) disk segments (`meta/`), and stages multipart upload parts in `.staging/` files.

## Build from Source and Release Binaries

Build the release binary from the repository root:

```bash run id=quickstart-build needs=repo os=linux timeout=600
cargo build --locked --release --manifest-path server/Cargo.toml
```

Release binaries are built by [`.github/workflows/release.yml`](../.github/workflows/release.yml) for each `v*` tag, one per target (`x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, and `aarch64-apple-darwin`), each with a `.sha256` file. Published releases are available on [GitHub Releases](https://github.com/iskandarnorazli/Awanfs/releases). In git, `dist/` tracks only [`dist/SHA256SUMS.txt`](../dist/SHA256SUMS.txt); on Windows, [`scripts/build_release_matrix.py`](../scripts/build_release_matrix.py) compiles the Windows release binary and `cargo check`s the three Linux targets into `dist/`:

```bash norun: cross-target release builder requires Linux cross targets and writes dist/
python scripts/build_release_matrix.py
```

### Install with Homebrew (macOS Apple Silicon & Linux)

AwanFS ships an in-repo Homebrew formula at [`packaging/homebrew/awanfs.rb`](../packaging/homebrew/awanfs.rb) (no separate tap repository) covering SHA-256 verified release binaries for macOS Apple Silicon (`aarch64-apple-darwin`) and Linux (`x86_64` / `aarch64` static `musl`), plus an offline vendored source build on Intel Macs and a `brew services` definition.

Modern Homebrew (`4.6+`) requires formulae to live inside a tap and rejects direct `brew install --formula <url>` or standalone `.rb` paths outside a tap. Stage the formula into a local tap and install it with `--formula`:

```bash norun: requires Homebrew and downloads published release binary
brew tap-new --no-git local/awanfs
curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/packaging/homebrew/awanfs.rb \
  -o "$(brew --repository local/awanfs)/Formula/awanfs.rb"
brew install --formula local/awanfs/awanfs
awanfs --version
```

To update to a newer published release later, re-download `awanfs.rb` into `"$(brew --repository local/awanfs)/Formula/awanfs.rb"` and run `brew reinstall --formula local/awanfs/awanfs`. For background daemon setup via `brew services`, see [Homebrew Service](how-to/services.md#homebrew-service-macos--linux).

## Start `awanfs` and Verify with AWS CLI

Start `awanfs` with static root keys (`AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`), then create a bucket, upload `hello.txt`, and download it back in `4` commands with [`aws`](clients.md). Running `awanfs` without credentials, `--config`, or `--allow-anonymous` exits with status code `2` ([`sigv4-auth`](../features.toml#L1858), [`server/tests/auth_test.rs`](../server/tests/auth_test.rs)).

### Linux (bash)

In terminal 1, start the server:

```bash norun: blocking foreground server command; run_doc_examples.py manages server lifetime
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./server/target/release/awanfs --port 9000 --data-dir ./s3-data
```

In terminal 2, create a [`buckets`](../features.toml#L1502) target, write `hello.txt`, and round-trip an [`objects`](../features.toml#L1643) payload:

```bash run id=quickstart-linux-cli needs=server os=linux
export AWS_ACCESS_KEY_ID=s3admin AWS_SECRET_ACCESS_KEY=s3secret AWS_DEFAULT_REGION=us-east-1 && aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
printf 'hello awanfs\n' > hello.txt && aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```

### Windows (PowerShell)

In terminal 1, start the server:

```powershell norun: blocking foreground server command; run_doc_examples.py manages server lifetime
$env:AWANFS_ACCESS_KEY="s3admin"; $env:AWANFS_SECRET_KEY="s3secret"; .\server\target\release\awanfs.exe --port 9000 --data-dir .\s3-data
```

In terminal 2, create a bucket, write `hello.txt`, and round-trip the payload:

```powershell run id=quickstart-windows-cli needs=server os=windows
$env:AWS_ACCESS_KEY_ID="s3admin"; $env:AWS_SECRET_ACCESS_KEY="s3secret"; $env:AWS_DEFAULT_REGION="us-east-1"; aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
"hello awanfs" | Set-Content -NoNewline hello.txt; aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```

### Health Check, Verification, and Cleanup (Optional)

If you want to check [`health`](../features.toml#L1968) readiness, list the uploaded object, or verify and clean up after the quickstart (also exercised by `j_quickstart` in [`scripts/verify_drive.sh`](../scripts/verify_drive.sh)):

```bash run id=quickstart-linux-verify needs=server os=linux
curl -sf http://127.0.0.1:9000/_awanfs/health/ready
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://quickstart-bkt/
cmp -s hello.txt hello.out
aws --endpoint-url http://127.0.0.1:9000 s3 rm s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 rb s3://quickstart-bkt
```

```powershell run id=quickstart-windows-verify needs=server os=windows
Invoke-RestMethod http://127.0.0.1:9000/_awanfs/health/ready
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://quickstart-bkt/
fc.exe /b hello.txt hello.out
aws --endpoint-url http://127.0.0.1:9000 s3 rm s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 rb s3://quickstart-bkt
```

See [Configuration](configuration.md) for flags, durability modes, TLS, and IAM policies, [Operations](operations.md) for Docker, `systemd`, health/metrics, and SSE key rotation, and [Clients](clients.md) for SDK and CLI recipes.

## Supported Operations Summary

See [`FEATURES.md`](../FEATURES.md) for live suite coverage and [`API_SPECIFICATION.md`](../API_SPECIFICATION.md) for full request/response details.

| Feature ([`features.toml`](../features.toml)) | Implemented Surface Today |
| :--- | :--- |
| [`buckets`](../features.toml#L1502) | `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets` (`prefix`, `max-buckets`, `continuation-token`), `GetBucketLocation`. |
| [`objects`](../features.toml#L1643), [`object-metadata`](../features.toml#L1103) | `PutObject` (`<= 5 GiB`, streaming `> 4 MiB`), `GetObject`, `HeadObject`, `DeleteObject`, `DeleteObjects` (`1..=1000` keys), `x-amz-meta-*` (`<= 2048 B`), standard HTTP metadata, `response-*` query overrides. |
| [`copy`](../features.toml#L1229) | `CopyObject` (`x-amz-copy-source`, `?versionId`, `COPY`/`REPLACE` metadata & tags directives, `x-amz-copy-source-if-*`; copies payload into a new needle). |
| [`listing`](../features.toml#L1363) | `ListObjectsV2` (`?list-type=2`), `ListObjects` (V1), `prefix`, `delimiter`, `max-keys`, `start-after`, `marker`, `continuation-token`, `encoding-type=url`, `fetch-owner`. |
| [`ranges`](../features.toml#L1603) | Single-span `Range: bytes=start-end`, `bytes=start-`, `bytes=-suffix` (`206` clamped / `416 InvalidRange`), RFC 9110 `If-Range`. `<= 4 MiB` objects may use `PayloadCache`; `> 4 MiB` objects & multipart objects stream via `PreadBody`. |
| [`multipart`](../features.toml#L1009) | `CreateMultipartUpload`, `UploadPart`, `UploadPartCopy`, `CompleteMultipartUpload` (`--allow-small-parts` optional), `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads`, `GET`/`HEAD ?partNumber=N`. |
| [`conditional`](../features.toml#L917) | Full RFC 7232 preconditions on `GetObject`, `HeadObject`, `CopyObject`, `UploadPartCopy`, `PutObject`, `CompleteMultipartUpload`, `DeleteObject`, and `DeleteObjects` (`If-None-Match`, `If-Match`, dates, size). |
| [`versioning`](../features.toml#L1271) | `PutBucketVersioning`, `GetBucketVersioning`, `ListObjectVersions`, `?versionId` on `Get`/`Head`/`Delete`/`Copy`/`Tagging`/`Attributes`, null versions for suspended buckets. |
| [`tagging`](../features.toml#L661) | Bucket & object `Put/Get/Delete*Tagging`, `PutObject`/`CreateMultipartUpload` `x-amz-tagging`, `x-amz-tagging-count`. |
| [`cors`](../features.toml#L540) | `Put/Get/DeleteBucketCors`, `OPTIONS` preflight, actual CORS response headers. |
| [`checksums`](../features.toml#L584), [`object-attributes-api`](../features.toml#L633) | `CRC32`, `CRC32C`, `CRC64NVME`, `SHA1`, `SHA256` on PUT/Multipart, `x-amz-checksum-mode: ENABLED`, `GetObjectAttributes` (`?attributes`). |
| [`sigv4-auth`](../features.toml#L1858), [`anonymous-and-presigned`](../features.toml#L1161), [`iam`](../features.toml#L1898) | `AWS4-HMAC-SHA256` header & presigned query URLs, `aws-chunked` chunk signature verification, `--allow-anonymous`, TOML `--config` IAM users & identity policies (`SigV4KeyCache` salted HMAC key cache). |
| [`compression`](../features.toml#L1921), [`compaction`](../features.toml#L1936), [`restart`](../features.toml#L1787), [`memory-budget`](../features.toml#L2067) | Per-bucket `zstd` level 1 in 64 KiB blocks, `group`/`fast`/`strict` durability (plus per-bucket `?durability`), automatic 32 GiB rollover, `>= 20%` dead-space auto-compaction, `--memory-budget` cache/body enforcement (`503 SlowDown`). |
| [`health`](../features.toml#L1968), [`metrics`](../features.toml#L1982), [`tls`](../features.toml#L1995), [`request-log`](../features.toml#L2041), [`access-log`](../features.toml#L2029), [`otlp-tracing`](../features.toml#L2054) | `/_awanfs/health/live`, `/_awanfs/health/ready`, `/_awanfs/metrics`, `/_awanfs/scrub`, `--cert`/`--key`/`--http-port`, stderr JSON request log, `--access-log`, `--otlp-endpoint`. |

## Running the Test and Verification Suites

Run all Rust unit and integration tests:

```bash run id=quickstart-cargo-test needs=repo os=linux timeout=900
cargo test --locked --no-fail-fast --manifest-path server/Cargo.toml
```

CI runs it on `ubuntu-latest`, `ubuntu-24.04-arm`, and `windows-latest`. `work_count_test.rs` pins the disk writes, syncs, reads, and copies of each request type; the nightly MinIO ratio check is [`benchmarks/ratio_check.py`](../benchmarks/ratio_check.py).

Representative suites in [`server/tests/`](../server/tests/):
- [`sparse_mmap_test.rs`](../server/tests/sparse_mmap_test.rs): 32 concurrent workers on legacy sparse mode (`AWAN_SPARSE_VOLUME=1` opt-in), boundary recovery, and trailing garbage detection.
- [`staged_mpu_test.rs`](../server/tests/staged_mpu_test.rs) & [`multipart_conformance_test.rs`](../server/tests/multipart_conformance_test.rs): 16 parallel part upload workers, abort cleanup, XML/ETag/`--allow-small-parts` validation.
- [`streaming_digest_test.rs`](../server/tests/streaming_digest_test.rs): SIMD vs `StreamingDigest::new_software_fallback()` across 9 buffer sizes, streaming PUT digest, and `BadDigest` tamper check.
- [`multipart_zero_copy_test.rs`](../server/tests/multipart_zero_copy_test.rs) & [`multipart_get_reads_test.rs`](../server/tests/multipart_get_reads_test.rs): single/multi-part ranges (`<= 4 MiB` and `> 4 MiB` positioned reads).
- [`edge_cases_test.rs`](../server/tests/edge_cases_test.rs), [`body_timeout_test.rs`](../server/tests/body_timeout_test.rs), & [`memory_admit_test.rs`](../server/tests/memory_admit_test.rs): path traversal, 0-byte objects, `SingleFlight`, `If-None-Match: *` contention, `408 RequestTimeout`, and `503 SlowDown`.
- [`meta_index_test.rs`](../server/tests/meta_index_test.rs) & [`tiered_meta_test.rs`](../server/tests/tiered_meta_test.rs): `ObjectMeta` layout, collision check, prefix scan, C-ABI FFI, `1,000,000`-object benchmark test, and leveled segment recovery.
- [`lifecycle_test.rs`](../server/tests/lifecycle_test.rs): XML roundtrip + `run_lifecycle_sweep` tests.
- [`multipart_sigv4_test.rs`](../server/tests/multipart_sigv4_test.rs), [`auth_test.rs`](../server/tests/auth_test.rs), & [`chunk_signature_test.rs`](../server/tests/chunk_signature_test.rs): SigV4, presigned URLs, skew checks, and `aws-chunked` verification.
- [`property_tests.rs`](../server/tests/property_tests.rs), [`volume_packing_test.rs`](../server/tests/volume_packing_test.rs), & [`wire_test.rs`](../server/tests/wire_test.rs): 500-case proptests, 4096B needle alignment/recovery, virtual-host vs path routing, and range clamping.
- End-to-end AWS CLI drive script: `bash scripts/verify_drive.sh`.
