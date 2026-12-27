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
- Add Linux `sendfile(2)` zero-copy fast path for large unencrypted, uncompressed plain-HTTP/1.1 GETs (single-extent and multi-extent multipart) with pinned volume/part fds across online compaction, `TCP_CORK` header/extent coalescing and non-blocking drain loop, and `awanfs_sendfile_hits_total` / `awanfs_sendfile_bytes_total` Prometheus counters: enabled by default for Range GETs `> 4 MiB` (already exempt from per-read payload CRC under Decision 46), and opt-in for Full GETs via `--sendfile-min <size|off>` / `AWAN_SENDFILE_MIN` (default `off` to preserve Decision 46 per-read payload CRC32C verification on Full GETs; strictly `> 4 MiB`, fail-closed exit `2` on `<= 4 MiB` or invalid sizes, preserving needle header magic + `header_crc32c` + `bucket_id` + `scrub.is_bad` verification before headers and bypassing TLS, HTTP/2, `HEAD`, `<= 4 MiB`, SSE-C/SSE-S3/SSE-KMS, compressed, and erasure-coded objects) (#767).
- Add opt-in dedicated `--website-listen <addr:port>` (`AWANFS_WEBSITE_LISTEN`) plain-HTTP static website listener backed by persisted `?website` bucket configurations, supporting virtual-host (`<bucket>.s3-website.<host>`, `<bucket>.s3-website-<region>.<host>`, `<bucket>.localhost`) and path-style (`/<bucket>/<key>`) routing, `IndexDocument`, `ErrorDocument`, `RedirectAllRequestsTo`, `RoutingRules` (`301`/`307`), `x-amz-website-redirect-location`, `Range` GET, strict `GET`/`HEAD`-only (`405 Method Not Allowed` with `Allow: GET, HEAD` otherwise), Public Access Block (`restrict_public_buckets` / `ignore_public_acls`) and anonymous public-read enforcement (fail-closed `403` on private buckets), malformed Host/traversal/backslash/NTFS-ADS (`::$DATA`)/CRLF injection blocking, and disabled-by-default behavior with explicit opt-in warning under `--profile production` (#904).
- Add in-repo Homebrew formula (`packaging/homebrew/awanfs.rb`) for checksum-verified macOS Apple Silicon and Linux static `musl` release binaries (with offline vendored source fallback on Intel Macs), `brew services` daemon definition, start/health/stop `brew test`, `macos-latest` CI workflow (`.github/workflows/homebrew.yml`), and Homebrew install/service docs (#658).
- Add opt-in hybrid post-quantum TLS 1.3 key exchange (`--features pq-tls`, `X25519MLKEM768` / `0x11EC` via pure-Rust FIPS 203 `ml-kem` + `ring` X25519) with `--pq-tls` (prefer with classical fallback) and `--require-pq-tls` (TLS 1.3 + `X25519MLKEM768` only, PSK resumption disabled, enforced across S3 and `--admin-listen`, with `awanfs status` support and `awanfs_tls_handshakes_total` / `awanfs_tls_pq_rejected_total` metrics) (#900).
- Add opt-in detached hybrid Ed25519 + NIST FIPS 204 ML-DSA-65 WORM Object-Lock notary receipts (`--features worm-notary`, `--worm-notary-key`, `awanfs notary-keygen`, `awanfs verify-receipt --json`, `GET /_awanfs/notary/pubkey`, `GET /{bucket}/{key}?notary-receipt[&versionId=...]`, RFC 6962 §2.1 `sealed_volume_root` receipts on volume rollover, `ClockGuardFrozen` `503` fail-closed guards, and `awanfs_notary_unattested_compliance_total` / `awanfs_notary_pending_volume_roots` metrics), stored strictly outside `AWN3` volumes with no on-disk volume format change (#900).
- Add reusable external async sink module (`server/src/sink.rs`) supporting atomic NDJSON file append (`file://`/`file:`), HMAC-SHA256 signed HTTP/HTTPS webhooks with TLS/mTLS and static + connection-time anti-SSRF validation, mTLS RFC 5424 Syslog over RFC 5425 octet-counting (`syslog+tls://`), bounded non-blocking backpressure (plus opt-in `DeliveryMode::StrictFailClosed` for `#901`), static + runtime secret redaction (`Authorization`, `X-Amz-Signature`, `X-Amz-Security-Token`, SSE-C customer keys), and `awanfs_sink_*` Prometheus metrics (`delivered`, `dropped`, `errors`, `queue_lag`, `queue_lag_high_water`), wired into `awanfs` via `--event-sink` (`AWANFS_EVENT_SINK`), `--event-sink-hmac-secret`, `--event-sink-ca`/`--event-sink-cert`/`--event-sink-key`, and `--event-sink-queue-size` subscribing to `S3ServiceState::subscribe_events` (`EventBus`) (#870).

### Security
- Add opt-in `--etag-mode md5|write-unique` (`AWANFS_ETAG_MODE`, default `md5`, fail-closed on unknown values): under `write-unique`, derive strong RFC 9110 opaque per-write 128-bit ETags incorporating a monotonic write generation counter and 128-bit CSPRNG salt across `PutObject` (buffered, streamed, and 0-byte), `PostObject`, `CopyObject` (cross-key, same-key metadata replace, streamed, compressed, and encrypted), `CompleteMultipartUpload` (preserving `-<N>` suffix), and internal access log delivery, preventing `A -> B -> A` `If-Match` CAS collisions while persisting identically across volume compaction and server restart with zero on-disk format changes (#898).
- Upgrade server-side encryption on-disk framing to `AWE2` + `TAG_SSE v3` (`FORMAT_VERSION = 4`), replacing the 32-bit multipart retry nonce prefix with a 64-bit random `hdr_prefix` + per-part `HKDF-SHA256` subkey and binding `(bucket_id, key, version_id, part_number, hdr_prefix)` into AES-256-GCM chunk AAD and wrapped-DEK/verifier metadata across SSE-C, SSE-S3, and SSE-KMS while keeping legacy `AWE1` / `TAG_SSE v1–v2` format-3 volumes read-compatible and committing the `format-3` and `format-4` upgrade fixtures (#881).

### Changed
- Eliminate per-request `HMAC-SHA256` secret-tag computation in `SigV4KeyCache::get_or_derive` using a per-process OS-CSPRNG-salted 256-bit dual-keyed SipHash-2-4-128 tag precomputed once per IAM user on load/reload (`Iam::parse`) and per `aws-chunked` stream (`ChunkVerifier`), add a lock-free all-atomic `HotEntry` fast slot zeroized on clear/drop, and accelerate SigV4 SHA-256/HMAC-SHA256 hashing via `ring` (`#[cfg(not(miri))]`) with single-pass `SignedHeaders` verification while preserving all `#858` security invariants (#879).

### Fixed
- Reclaim tombstoned in-memory `StorageEngine` row slots (`free_rows`), remove deleted row indices and empty buckets from `hash_slots` on `delete_object`, and compact `key_arena` whenever dead key bytes exceed 2x live bytes while preserving strict disjointness with `spill_index` (#849).

## [0.3.0] - 2026-12-22

### Security
- Enforce Unix `0o077` permission checks on TLS `--key` files (`server/src/tls.rs`), close stat-then-read TOCTOU windows and zeroize loaded secret buffers in `Iam::load`, `SseMasterKey::from_file`, and `tls::load_certified_key_with_stamps`, and upgrade `ReloadingIam`, `ReloadingCert`, and `ReloadingClientCa` change detection from `mtime`-only to full `(mtime, len, ino, ctime)` `FileStamp` (#884).
- Fail closed (`500 InternalError`, empty body on `HEAD`, deny on `DeleteObjects`) when `object_view_for` fails on an offline-drive erasure-coded object during `resolve_object_meta`, `version_get_response`, `get_object_acl`, or `put_object_acl`, and require caller identity-policy `Allow` for cross-account IAM users on Step 5 ACL evaluation (`server/src/authz.rs`) (#884).
- Stream erasure-coded `GET`/`Range GET` stripe-by-stripe (`VolumePool::open_ec_range_stream` + `EcStreamBody`), stream `CompleteMultipartUpload` `FULL_OBJECT` checksum hashing for encrypted and unmapped parts (releasing XML admission before streaming to avoid budget deadlock and verifying 0-byte encrypted part GCM tags), and stream compressed `CopyObject` (`stream_copy_compressed_object`) within `BodyBudget` instead of full-object heap buffering, plus implement native OS boot-ID lookup on Windows (`HKLM\HARDWARE` volatile hive creation time + `PrefetchParameters\BootId`) and macOS (`kern.bootsessionuuid`) for warm-restart `ClockGuard` detection (#884).
- Pin `Dockerfile` and `release.yml` base images to multi-arch `@sha256` digests, scope `docker.yml` `packages: write` and `release.yml` `contents: write` strictly to tag-only publish jobs with pinned PGP fingerprint verification (`FB5DB77FD5C118B80511ADA8A6310ACC4672475C`) on downloaded AWS CLI bundles, switch `deploy/systemd/awanfs.service` from `DynamicUser=yes` to `User=awanfs`/`Group=awanfs`, enforce `automountServiceAccountToken: false` + `defaultMode: 288` (`0440` root:fsGroup) + `required` credentials in the Helm chart (verified live in `kind` with `tls.enabled=true`), and add `read_only: true` + `pids_limit: 256` to `deploy/compose/docker-compose.yml` (#884).
- Enforce DNS-rebinding `Host`/`:authority` and loopback/same-host `Origin` allowlists (`403 Forbidden`, rejecting arbitrary public IP `Origin` values and unbracketed IPv6, with bounded distinct-host refusal logs) and `Cache-Control: no-store, no-cache, must-revalidate, max-age=0` on `/_awanfs/*` admin endpoints (`server/src/hostcheck.rs`), disable HTTP/1.1 connection upgrades and reject non-ASCII or stacked `Upgrade` headers, and add bounded-TTL `ScopedCapability` tokens (#905).
- Harden auth-before-hold and dormant probes: keep `/_awanfs/*` probes strictly non-waking, fail `/_awanfs/health/ready` closed (`503`) on poisoned volumes or `0` online pool drives while surfacing `x-awanfs-clock-frozen: true` when `ClockGuard` is frozen, add cancel-safe `SingleFlight` (`fsm::single_flight_step`) and `30s` bounded wait caps on `SingleFlight` and `DurableWait`, enforce `s3`-only scope + duplicate conflicting field rejection + stacked `Authorization`/query credential rejection + zero-wait pre-auth budget (`10s` deadline) on `PostObject`, reject duplicate `Authorization` parameters / stacked `x-amz-content-sha256` / presigned `STREAMING-*`, and default `ClusterRpcAuth` to `DenyAll` with fail-closed `403` on unlisted routes (`CLUSTER_RPC_ROUTES`), wired peer auth across Raft/router/replication/repair RPCs, and configurable `allowed_rpc_hosts` for DNS-named peers (#905, #799).
- Fix two `ClockGuard` compliance-bypass bugs in `server/src/clock.rs` uncovered by `ClockGuard.tla` and `ClockGuardTrace`: cap `last_trusted_wall_ns` against monotonic anchor drift so slow-boil + cold-reboot cannot clear a freeze, and preserve the same-boot anchor across freeze recovery so freeze-bounce cannot ratchet the anchor forward (#905, #800).

### Added
- Implement RFC 9110 `If-Range` support on `GetObject` (strong ETag or exact HTTP-date serves `206`, weak `W/` ETags and mismatches fall back to `200`), return empty bodies on `HEAD` `416`/`500`, enforce `UploadPart` `411 MissingContentLength` and `UploadPartCopy` `Content-Range: bytes */<size>`, and expand `S3ErrorCode` to 42 explicit variants (#905).
- Add machine-checked cross-client parity contracts (`contracts/client-parity/{rpc_coverage,error_mapping,output_resume}.json`), AST model-to-code drift pinning (`verification/tla/modelled-code.json`, 144 Rust symbols), 12-layer architectural import fencing (`layers.json`, 248 files), 4 new TLA+ specs with live post-commit trace replays (`ClockGuard`, `PoolErasure`, `RebalanceMove`, `ResumableStream`; 87 TLC configs total), 9 additional Kani FSM proofs (22 total), and `clock_checkpoint` + `bucket_logging_xml` libFuzzer targets (42 targets total, all `>= 3` seeds) (#905, #799, #800).

### Fixed
- Commit rebalance cutover (`CommitCutover`) only after Phase 2a/2b cluster RPCs succeed (`server/src/cluster/repair.rs`), handle `DropLeader` refusals cleanly in `ClusterState`, and align `README.md`, `site/index.html`, `FORMAT.md` (30-byte `AWEC` header), `docs/admin-openapi.yaml`, `docs/reference/metrics.md`, `features.toml`, and root specs with the live codebase (#905, #799, #902, #903, #904).

## [0.2.2] - 2026-12-16

### Fixed
- Fix `aarch64-unknown-linux-musl` compilation in `server/src/sandbox.rs` by defining `SYS_KEXEC_FILE_LOAD = 294` (`__NR_kexec_file_load`) where `libc` omits `SYS_kexec_file_load`, and silence `unused_mut` on non-`x86_64` Linux targets (#886).

## [0.2.1] - 2026-12-16

### Security
- Enforce strict S3 SigV4 header scope (`host`, time header, `x-amz-content-sha256`, and all present `x-amz-*` headers required in `SignedHeaders`, blocking PickBucket and unsigned control-header injection), reject dual-auth and non-`s3`/date-mismatched credentials, verify `x-amz-content-sha256` across all 20 control-plane body-bearing endpoints, enforce mandatory `x-amz-trailer` checksums and decoded-length/truncation checks, and use parsed XML checksums in `CompleteMultipartUpload` (#882).
- Bound needle keys (`<= 1024` bytes) and attrs (`<= u16::MAX`) in `VolumeManager` and validate keys in `DeleteObjects`, gate `x-amz-decoded-content-length` behind `is_aws_chunked()`, enforce 5 GiB caps and `BodyBudget` on `CopyObject`/`UploadPartCopy`, authorize SSE-C before `?partNumber=` inspection, switch multipart `upload_id` to 128-bit CSPRNG with active upload cap and atomic staging temp files, and validate EC manifest `ec_id` characters (#882).
- Clear unauthorized ACL grants on Object Lock and bucket metadata operations, enforce secondary IAM/policy action checks (`s3:PutObjectRetention`, `s3:PutObjectLegalHold`, `s3:PutObjectAcl`, `s3:PutObjectTagging`, `s3:PutBucketAcl`) on write headers, dispatch `s3:*ObjectVersion*` IAM actions for versioned operations, enforce `ObjectWriter` ownership on bucket policies, restrict `Principal::Root` policy recovery to root-owned buckets, return direct `404 NoSuchKey` in `allow_missing_404`, remove `--allow-anonymous` `ExplicitDeny` bypass in `DeleteObjects`, add exact IPv4/IPv6 CIDR interval-union coverage in PAB `compute_is_public()`, canonicalize IPv4-mapped IPv6 and RFC3339 offsets and case-sensitive tag keys and finite numbers in policy conditions, serialize PAB checks with policy writes, fix `S3Only` vhost shadowing on `/_awanfs/*`, fail startup on corrupt security configurations in `buckets.manifest`, and harden `--profile production` (require `--data-dir`/`--pool-dirs`, loopback `--admin-listen`, forbid per-bucket `fast` and test flags, forbid hot-reloading users under `--allow-anonymous`, block all published repository secrets, and ship commented-out example entries in packaged `/etc/awanfs/awanfs.toml`) (#882).
- Cap XML nesting depth (`MAX_XML_DEPTH = 32`) and `PostObject` multipart preamble size, redact presigned signatures and escape CR/LF in access logs, match actual CORS requests against the real HTTP method, expand Linux seccomp denylist with x32 ABI blocking, invoke explicit `System32\icacls.exe /L` in Windows service setup, assert `--version` equality in `awanfs update`, cap `admin_cli` response bodies, add a 10s OTLP export timeout, require explicit `ClusterRpcAuth` in `ControlPlaneNode::start()` with token propagation in `post_json()` and `ClusterState` bounds, and harden `install.sh`, `install.ps1`, and `docker-compose.yml` (#882).

## [0.2.0] - 2026-12-15

### Added
- Add `.ec` erasure-coded shard background scrubbing to `ScrubManager` / `/_awanfs/scrub`, multi-drive `--pool-dirs` / positional multi-dir read-only support to `awanfs inspect-volume`, `AWANFS_POOL_DIRS` forwarding and multi-drive ACL grants to `awanfs service install`, staged path segment validation in `decode_manifest_v1`, black-box CLI tests for `--pool-dirs` and 6 flags, and expanded DST coverage for `VolumePool`, multipart `.staging/` reclaim, and `ClockGuard` forward jumps (#864).
- Add chained 5-stage 24h GitHub Actions soak workflow (`.github/workflows/soak-24h.yml`), stdlib single-node and 4-drive JBOD/Reed-Solomon EC + multi-node cluster soak driver with RSS/FD/p99/integrity ceiling guards and real Linux `tmpfs` `ENOSPC` exhaustion & compaction recovery verification (`tests/soak/run_soak.py`, `tests/soak/test_run_soak.py`), and `ENOSPC` recovery runbook (`docs/how-to/enospc-recovery.md`) (#769).
- Add multi-node deterministic simulation testing (DST) across 3-node and 4-node virtual clusters with seeded partitions, drops, duplicates, crash-restarts, failovers, repairs, rebalances, TLA+ invariant/oracle checks, and negative-control tests (`cluster_dst_test`), plus the `cluster_rpc` libFuzzer target for cluster RPC JSON decoding and FSM invariants (#799).
- Add leader-driven background anti-entropy catch-up repair (frame streaming and snapshot fallback with state-digest verification), rack-aware two-phase partition rebalancing (`rebalance_move_step`), and graceful `epoch + 1` lease handover (`TransferLease`) for node join and drain (#799).
- Add cluster-wide S3 request routing and leader forwarding, read-index follower reads, automatic epoch-fenced leader failover with log reconciliation, and linearizable conditional `PUT`/`DELETE` CAS (`If-None-Match: *`, `If-Match`) across failover (#799).
- Multi-drive JBOD volume pools (`--pool-dirs` / repeatable `--data-dir` / `AWANFS_POOL_DIRS`) and hybrid SIMD Reed-Solomon (`K+M`) erasure coding: small objects write whole `FORMAT_VERSION = 3` needles across least-loaded drives without chunk-splitting write amplification, large objects (`>= 5 MiB`) stripe into per-drive CRC32C-verified `.ec` sidecar shards surviving up to `M` drive dropouts with transparent reconstruction on `GET`/`Range GET`, clean `503 ServiceUnavailable` on `M+1` failures, and `awanfs_erasure_degraded_reads_total`, `awanfs_erasure_reconstructions_total`, and `awanfs_pool_drives_online` metrics on `/_awanfs/metrics` (#27).
- Add partition log shipping, 3-replica quorum durability (`fast`/`group`/`strict`), and epoch-fenced follower replay under `<data-dir>/cluster/replication/` (#799).
- Add openraft multi-node control plane for membership, rack-aware partition map, and epoch-fenced leader leases (#799).
- S3 static website hosting bucket configuration (`PutBucketWebsite`, `GetBucketWebsite`, `DeleteBucketWebsite` on `?website`), validating `<WebsiteConfiguration>` XML (`IndexDocument/Suffix`, optional `ErrorDocument/Key`, `RedirectAllRequestsTo`, and up to 50 `RoutingRules`), returning `404 NoSuchWebsiteConfiguration` when unset and `204 No Content` on delete, and persisting per-bucket configuration in `buckets.manifest` (`ConfigKind::Website`) across restart and compaction (#801).
- Buffered S3 server access log object delivery into configured `TargetBucket`/`TargetPrefix` destinations (`<TargetPrefix><YYYY-MM-DD-HH-MM-SS>-<UNIQUE>`), with periodic background flushing, clean-shutdown flushing, non-recursive internal writes for self-logging buckets, and zero impact on `--access-log` or structured stderr JSON request logs when unconfigured (#802).
- Per-bucket durability (`group`, `fast`, or `strict`, defaulting to global `--durability` / `AWANFS_DURABILITY`), persisted in `buckets.manifest` (`ConfigKind::Durability`), configurable via `CreateBucket` (`x-awanfs-durability`) and `GET`/`PUT`/`DELETE /{bucket}?durability`, surfaced via `HeadBucket` (`x-awanfs-durability`) and `/_awanfs/metrics` (`awanfs_bucket_durability_info`, `awanfs_durability_writes_total`), and verified with a mixed-mode TLA+ safety property in `verification/tla/GroupCommit.tla` (#359).

### Security
- Gate all global fault-injection switches out of release builds (`#[cfg(any(test, debug_assertions, feature = "fault-injection"))]`), pin `awanfs update` HTTPS redirects to the origin or official GitHub release CDN hosts, bind `.sha256` filename tokens to the requested release asset, support `AWANFS_RELEASE_ED25519_PUBKEY` / `AWANFS_UPDATE_REQUIRE_SIG=1`, and add multi-key rotation arrays plus live hot-reload (`SIGHUP` + polling) to `SseKmsStore` (#860).
- Harden `--sandbox` Landlock rules to include `/proc/sys/kernel/random/boot_id` (preserving `#800` warm-restart `ClockGuard` detection) and all `--pool-dirs` / repeated `--data-dir` paths, route auth/policy/Object Lock retention timestamps through `sample_clock()` and serialize lifecycle incomplete-MPU aborts under `lock_key` + `check_clock_jump()`, replace plaintext secrets in `SigV4KeyCache` with a per-instance salted HMAC tag under a bounded capacity cleared on `ReloadingIam::reload()`, and protect Windows service `Environment` registry keys with a restricted `SYSTEM`/`Administrators`/`NT SERVICE\awanfs` DACL before writing forwarded credentials (#858).
- Evaluate bucket-policy `aws:SecureTransport` from per-connection `ConnectionInfo::tls` across single-object operations and batch `DeleteObjects` (blocking `--http-port` TLS-policy bypasses), reject unknown/malformed CLI flags and single-directory `--pool-dirs` in `startup::parse`, enforce `--profile production` secret strength and default-secret bans during `ReloadingIam::reload`, and apply `--max-connections` to `--admin-listen` (#855).
- Freeze lifecycle expiration (`lifecycle.rs`) and Object Lock `COMPLIANCE` retention release (`fsm.rs` / `s3_api.rs`) whenever forward wall-clock skew exceeds monotonic elapsed time by more than `900s` (15 minutes), backed by an atomic `<data-dir>/clock.checkpoint` (`tmp + fsync + rename`), structured stderr warnings, and `awanfs_clock_jump_frozen` / `awanfs_clock_jump_events_total` Prometheus metrics on `/_awanfs/metrics` (#800).

### Changed
- Replace the generic `"An error occurred."` fallback in `S3ErrorCode::description` with explicit AWS S3 error descriptions for all 9 remaining variants (`AccessDenied`, `BucketAlreadyExists`, `BucketAlreadyOwnedByYou`, `InternalError`, `InvalidArgument`, `InvalidBucketName`, `InvalidDigest`, `MalformedXML`, `MethodNotAllowed`) and regenerate `docs/reference/error-codes.md` (#785).
- Wire parent-directory `sync_dir` on volume creation and manifest flushes, and expand the `SimFs` DST fault model with un-fsynced directory-entry / torn-rename recovery and combined S3 stateful DST (#771).

### Fixed
- Fix JBOD/erasure-coding correctness: add version-aware `EcObjectRecord` keying and boot/GET/Range/CopyObject reconstruction, clean up superseded `.ec` shards and `.json` manifests on EC overwrite, route EC deletion through `delete_unversioned_commit_locked` and `remove_version_commit_locked` (covering `DeleteObject`, `DeleteObjects`, `DELETE ?versionId=`, and lifecycle without breaking delete markers), stream EC striping directly from disk via `NeedlePayloadReader` with rollback on failure, replicate `buckets.manifest` on every `BucketConfigStore` mutation, unify monotonic pool volume-ID allocation across `roll_volume` and `roll_pool_volume`, preserve unversioned/version-delete tombstones across older peer pool volumes during compaction, and target oldest active pool volumes in `--reclaim-within` (#862).
- Verify `aws-chunked` trailing `x-amz-checksum-*` values on buffered and streamed `PutObject` and `UploadPart`, persist streamed `PutObject` checksums via atomic `0x200` attribute updates, prevent `CompleteMultipartUpload` vs `AbortMultipartUpload` orphaned manifest needles via `CompleteClaim`, compute plaintext MD5 ETags and strip multipart attributes on `CopyObject` from unencrypted multipart sources, propagate `buckets.manifest` persistence errors in `CreateBucket`/`DeleteBucket`, and tighten `UploadPart` `partNumber`/`Content-MD5`, `put_bucket_durability`, `put_object_acl` locking, and HTTPS POST `<Location>` (#851).
- Close group-commit poison TOCTOU race under mixed durability (`volume.rs`), add crash-safe empty-volume zero-inode superblock recovery and timestamp+CRC superblock rewrites, add missing parent-directory `sync_dir` calls across multipart, bucket manifest, and pool renames, verify superblock CRC32C and `volume_id` on open and read-only inspect, guard `NeedleHeader::checked_total_len` and `AlignedBuffer::new` against arithmetic overflow, and preserve injected `Clock` plus the 24-bit `MAX_VOLUME_ID` bound on volume rollover (#846).
- Propagate metadata spill-segment corruption and I/O errors (`ERR_SPILL`) as HTTP `500 InternalError` across `GET`/`HEAD`/`ListObjects`/`ListObjectsV2`/`ListObjectVersions`/`CopyObject`/`UploadPartCopy`/`GetObjectAttributes`/`ACL`/`Tagging` and abort online compaction instead of treating unreadable spill entries as missing, cap `bucket_id` at `u16::MAX` (`400 TooManyBuckets`), and thread the injected `Clock` into `SpillIndex` (#848).
- Reclaim completed multipart `.staging/<upload_id>` directories and evict dead `staged_mmaps`/`completed_extents` on durable overwrite, delete, version delete, and online compaction (including `--reclaim-within` and `--durability fast`), and bound `MultipartManager` `staged_mmaps` (`512`) and finished upload state caches (`4096`) to prevent disk and memory exhaustion during long-running multipart workloads (#843).
- Order multi-drive JBOD pool boot replay by `created_at_ns` per unversioned key so newer overwrites and deletes on lower volume IDs are never overwritten or resurrected by older needles on higher volume IDs (#840).
- Prevent online compaction (`compact_oldest_volume`, `perform_online_compaction`, `auto_compact_once`) from sealing or deleting active JBOD pool volumes on drives `0..N-2`, and apply `set_volume_span` (`--volume-size`) across every open pool drive volume (#838).
- Preserve the `-<part_count>` multipart ETag suffix in `ListObjects` (v1) and `ListObjectsV2` (v2) responses so listed ETags match `CompleteMultipartUpload` and `HeadObject` (#821).
- Fix `glob_match` in IAM identity and bucket policy evaluation so wildcard `*` patterns match keys or strings containing literal `*` characters (#803).

## [0.1.1] - 2026-12-08

### Fixed
- Bundle `server/features.toml` inside the published crate and package `.deb`/`.rpm` installers from the static `musl` Linux binaries (fixing `debian:12` `arm64` glibc compatibility), while restricting GitHub Release downloads to `awanfs-*` artifacts (#788).
- Update `Dockerfile` to copy `server/features.toml` into `/src/server/`, trigger Docker CI on server manifest/registry changes, and fall back to `:latest` in the upgrade check if `origin/main`'s Dockerfile fails to build (#792).

### Security
- Update `serde_json` (`1.0.154` -> `1.0.157`, resolving `RUSTSEC-2026-0649` and `RUSTSEC-2026-0650`) across all tracked lockfiles (`server/Cargo.lock`, `tests/clients/rust-sdk/Cargo.lock`, `tests/ecosystem/object-store/Cargo.lock`) and update yanked `pin-project-lite` (`0.2.17` -> `0.2.19`) in `server/Cargo.lock` (#790).

## [0.1.0] - 2026-12-08

The first numbered release. Stored format version 3 (`FORMAT.md`); there is no older
numbered release to upgrade from.

### Added
- Automated documentation example runner and marker validator (`scripts/run_doc_examples.py`, `scripts/test_run_doc_examples.py`) plus the `Docs examples` CI workflow (`.github/workflows/docs-examples.yml`), marking every fenced block in `README.md` and `docs/*.md` as `run` or `norun: <reason>` and fixing the Go and Rust client examples in `docs/clients.md` (#666).
- `docs/how-to/backup.md`: back up a running server with a filesystem snapshot; CI snapshots
  btrfs under writes, checks the restore, and verifies a corrupted restore fails (#674).
- Standalone binary self-update (`awanfs update [--check] [--version vX.Y.Z] [--force]`): checks GitHub Releases over HTTPS (`hyper` + `tokio-rustls` + `rustls-native-certs`), verifies SHA-256 (and optional Ed25519 `.sig` via `AWANFS_UPDATE_PUBKEY`), smoke-checks `<new-bin> --version`, guards package-managed (`.deb`/`.rpm`) and container installs unless `--force`, never auto-restarts daemons, and swaps atomically on Unix or via `.old` on Windows (#714).
- Manim vendor-architecture comparison (`docs/assets/arch-vs-vendors.gif`) and binary/container footprint (`docs/assets/arch-footprint-comparison.gif`) animations plus the measured footprint comparison table in `docs/architecture.md` citing DX run `47694190287` (#754).
- Manim-generated architecture walkthrough GIFs (`docs/assets/arch-write-path.gif`, `docs/assets/arch-columnar-index.gif`, `docs/assets/arch-multipart-extents.gif`, `docs/assets/arch-recovery-compaction.gif`), reproducible scene suite (`scripts/manim/arch_scenes.py`, `scripts/test_arch_scenes.py`), and responsive Light/Dark visual walkthrough cards at the top of `docs/architecture.md` (#751).
- High-contrast light/dark competitor comparison bars on `site/index.html` and `docs/assets/bench-*.svg`, plus an interactive multi-store SVG/JS benchmark explorer embedded on `site/index.html` and `docs/benchmarks.md` (`scripts/export_bench_data.py`, `scripts/test_export_bench_data.py`) tracing every point to committed `measurements/` reports and CI run IDs while marking unmeasured cells explicitly as `not measured` (#728).
- Cloud S3 migration and zero-downtime two-phase cutover guide (`docs/migrate-from-cloud-s3.md`) covering AWS S3, Cloudflare R2, Backblaze B2, DigitalOcean Spaces, and Wasabi differences, KMS remapping, IAM/policy rewrites, egress-safe sync flags, rollback steps, and CI verification (`scripts/verify_cloud_migration_cutover.sh`, `.github/workflows/cloud-migration-cutover.yml`) (#733).
- Multi-store migration guide (`docs/migrate-from-s3-stores.md`) and CI verification (`scripts/verify_store_migrations.sh`, `.github/workflows/store-migrations.yml`) migrating Garage (`v2.5.0`), SeaweedFS (`4.54`), and RustFS (`1.0.5`) buckets into AwanFS and verifying objects, ETags, metadata, tags, policies, lifecycle rules, and versioning where supported (#732).
- End-to-end live install DX smoke verification across `crates.io`, GitHub Releases (`install.sh`, `install.ps1`, `.deb`, `.rpm`), and GHCR container image (`scripts/verify_live_install.py`, `scripts/test_verify_live_install.py`, `.github/workflows/verify-live-install.yml`) (#730).
- `docs/ecosystem-compatibility.md`: automated ecosystem compatibility matrix and DX config notes across 9 third-party S3 adapters and connectors (`duckdb`, `polars`, `pyarrow-s3fs`, `opendal`, `object-store`, `restic`, `litestream`, `s5cmd`, `django-storages`) generated by `scripts/render_ecosystem_compat.py` (#731).
- Multi-store single-node S3 benchmark harness (`benchmarks/multistore_bench.py`, `.github/workflows/bench-multistore.yml`) comparing AwanFS, MinIO, RustFS, Garage, SeaweedFS, HS5, and VersityGW at their defaults across 4 KiB to 1 GiB PUT and GET workloads, concurrencies, and core counts with Markdown and structured JSON export (#727).
- Native Windows service mode (`awanfs service install|uninstall|start|stop|status`): registers `awanfs` as `NT SERVICE\awanfs` with boot auto-start, crash restart recovery, directory/file ACLs, graceful SCM stop/shutdown handling, file logging under `%ProgramData%\awanfs\logs\awanfs-service.log`, and Windows Event Log reporting (#664).
- Developer-experience benchmark (`benchmarks/dx_first_object.py`, `.github/workflows/bench-dx.yml`) measuring time to first 1 KiB object and errors before success across install paths for AwanFS, Garage, RustFS, and SeaweedFS (#673).
- `docs/client-compatibility.md`: automated client compatibility matrix across 10 S3 clients and SDKs (`aws-cli`, `boto3`, `rclone`, `s3cmd`, `mc`, `go-sdk`, `js-sdk`, `java-sdk`, `dotnet-sdk`, `rust-sdk`) generated by `scripts/render_client_compat.py` (#670).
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
- `awanfs init-config` prints a starting config with random keys; `awanfs check-config` reports
  what the server would refuse at startup, without starting it (#659).
- Linux `--sandbox` (`AWANFS_SANDBOX`): Landlock filesystem restriction and seccomp syscall
  denylist applied before the runtime starts (#632).
- Container image uses `gcr.io/distroless/cc-debian12` (UID 10001, no shell or package
  manager) and passes smoke tests under `--read-only --cap-drop=ALL` (#630).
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

### Changed
- Overhaul documentation into Diataxis Tutorial, How-to guides, generated Reference (`settings.md`, `admin-api.md`, `metrics.md`, and runtime handler/enum `error-codes.md`), and Explanation pages, bringing the 10-task docs-only reader trial from `4 done / 6 partial` to `10 done / 0 partial` (`measurements/2026-12-07-docs-task-trial-after.md`) (#669).
- Replace the six 854x480 architecture walkthrough GIFs in `docs/architecture.md` with crisp 1920x1080 (30 fps, H.264 `yuv420p`, `+faststart`) looping HTML5 `<video>` MP4 animations rendered by `scripts/manim/arch_scenes.py` (#773).
- Extend `benchmarks/multistore_bench.py`, `benchmarks/core_scaling.py`, and `.github/workflows/bench-multistore.yml` to support `MIXED` (80% GET / 20% PUT), `RANGE_GET` (4 KiB RFC 9110 `Range: bytes=0-4095` HTTP 206), `--merge-inputs` report merging, and parallel per-core CI matrix sweeps (#757).
- Switch the architecture Manim walkthrough card grid (`main .awan-arch-grid` in `docs/theme/custom.css`) from two columns to a single full-width column (`1fr`) so all six architecture GIFs in `docs/architecture.md` render large and readable (#758).
- Scope Interactive Multi-Store Scaling Explorer slider and X-axis ticks to measured operations with nearest-tick snapping, show `<N>/<M> stores measured` coverage badges, replace stale `"not measured (pending #727)"` fallbacks with `"not measured in this slice"`, and merge supplementary `measurements/multistore-s3-*.json` files in `scripts/export_bench_data.py` (with `--check`) (#756).
- Remove the `16-Core Laptop Benchmark` table from `docs/benchmarks.md` (and `16-core comparison` from `README.md`), and convert the Interactive Multi-Store Scaling Explorer's Object Size, Concurrency, and Server Cores controls to accessible stepped `<input type="range">` sliders with live value badges, clickable ticks, and high-contrast light/dark styling (`docs/assets/bench-charts.js`, `docs/assets/bench-charts.css`) (#750).
- Cleaner `README.md` overview, single-node maturity summary linking S3/client compatibility and MinIO migration guides, live docs links, and updated repository About metadata (#729).
- Verbatim 4-command Linux bash and Windows PowerShell `release-binary` quickstarts in `docs/quickstart.md` and `README.md`, aligned with `benchmarks/dx_first_object.py` (#735).

### Fixed
- Count copied payload bytes (`work.payload_copy(hdr.payload_size)`) on `VolumeManager::copy_needle_from` fallback copies so `awanfs_payload_copy_bytes_total` and `bench-compaction-cost.yml` reflect payload bytes copied during compaction (#710).
- Windows `awanfs update` now retries transient sharing violations (`os error 32`) during the `.old` binary swap (#764).

### Security
- Secret keys are wiped from memory when dropped, kept out of debug output, and the SSE
  master key file is refused when others can read it (#501, #602, #642).
