# Security policy

AwanFS is not production-ready yet (see the status in README.md). Reports are still welcome.

## Reporting a vulnerability

Report it privately through GitHub: **Security → Report a vulnerability** on this repository. Do not open a public issue.

Please include the version (commit), the platform, and the smallest request sequence that shows the problem. You will get an answer within 7 days.

## Scope

In scope: the `awanfs` binary and its crate, including request parsing, SigV4 checks, multi-account authorization, IAM policies, TLS, and the on-disk format (a crafted volume or index that crashes or corrupts recovery).

Out of scope: the benchmark scripts, and deployments that disable authentication (`--allow-anonymous`).

## Multi-Account Threat Model and Authorization Order

Every request follows a single pipeline: `authenticate` produces a `Principal` (`Root`, `User { account, name, id }`, or `Anonymous`), `resolve_bucket` loads the bucket manifest (returning `404 NoSuchBucket` before authorization if the bucket does not exist, except service-level operations and `CreateBucket`), and `authz::authorize` returns a typed `Decision` (`Allow` or `Deny`) with an audit `Reason`. Handlers in `server/src/ops/` receive only `Authorized` requests and never inspect credentials or evaluate access rules directly.

- **Account isolation:** Each bucket has an owner account stored in `buckets.manifest` (legacy buckets without an owner belong to `"root"`). Objects written by an account other than the bucket owner carry `TAG_OWNER` (`0x0030`) in their attribute blob. Same-account IAM users share ownership; cross-account access requires an explicit grant (bucket policy or ACL) and is otherwise denied even when a user has wildcard identity permissions (`s3:*`).
- **Evaluation order:** `authz::authorize` enforces explicit deny before allow across identity policies, bucket policies, ACLs, and Public Access Block settings, ending with default deny:
  1. Explicit `Deny` in identity policy or bucket policy -> `Deny`
  2. Public Access Block filtering (`block_public_acls`, `ignore_public_acls`, `block_public_policy`, `restrict_public_buckets`) -> rejects or ignores public ACLs and public bucket policies
  3. Caller's account owns the resource -> `Allow` when `Root` (always unless denied in step 1) or when identity policy allows
  4. Bucket policy allows the action for this principal and its conditions hold (when not blocked by Public Access Block `restrict_public_buckets`) -> `Allow`
  5. ACL on the resource grants the permission (when bucket ownership is not `BucketOwnerEnforced` and not ignored by Public Access Block `ignore_public_acls`) -> `Allow`
  6. Default deny -> `Deny`
- **Anonymous access (Decision 40 / #122):** When users are configured in `--config`, `--allow-anonymous` is refused at startup (exit code 2), preventing an open bypass of IAM or multi-account rules. When `--allow-anonymous` is not set, unsigned requests authenticate as `Principal::Anonymous` and are governed strictly by `authz::authorize` (allowed only by explicit public bucket policy with `Principal: "*"` or `AllUsers` ACL grant when allowed by Public Access Block, returning empty `<Buckets>` on `ListBuckets`).

## Server-Side Encryption (#121) Threat Model

Server-side encryption (`SSE-C` in PR 1; `SSE-S3` and `SSE-KMS` in PR 2/PR 3) protects object payload bytes at rest in volume needles and staged multipart part files using AES-256-GCM (`AWE1` 64 KiB chunk framing, `FORMAT.md`).

- **Disk thief (offline access to volume `.dat`/`.idx`, `.staging/`, `buckets.manifest`):**
  - Learns: bucket names, object keys, logical `plaintext_size`, timestamps, attributes (`x-amz-meta-*`, tags, owners, retention/legal hold — stored unencrypted as in S3), ETags (`SSE-S3` preserves the single-part plaintext MD5 ETag matching AWS S3; `SSE-C` and `SSE-KMS` store opaque ciphertext ETags), and `TAG_SSE` (`0x0050`) metadata (`mode`, `key_md5`, 128-bit `key_salt`, HMAC `verifier_mac`, 32-bit `nonce_prefix`, and for SSE-KMS: `key_id` and canonicalized encryption context JSON).
  - Cannot learn: object plaintext bytes, the SSE-C customer key (never written to disk), or the unwrapped SSE-S3 / SSE-KMS DEKs.
  - Cannot forge/tamper: every 64 KiB chunk carries a 16-byte GCM tag whose AAD binds `"AWE1"`, `part_number`, `chunk_index`, and `is_last_chunk`, rejecting bit-flips, truncation, extension, or chunk/part reordering before releasing bytes.
- **Log reader (access to stderr request logs, `--access-log`, or OTLP traces):**
  - Learns: request paths, bucket/key names, HTTP status, timing, error codes, and `key_md5` response headers if logged.
  - Cannot learn: the raw SSE-C customer key (`x-amz-server-side-encryption-customer-key` / `x-amz-copy-source-server-side-encryption-customer-key`) or plaintext bytes; customer keys are excluded from `Debug` formatting, logs, and traces, and key, DEK, and `Awe1EncryptWriter` plaintext chunk buffers are zeroized on drop.
- **Malicious client (network attacker or unprivileged caller):**
  - Cannot decrypt SSE-C objects without possessing the exact 32-byte key: verification checks both `key_md5` and the salted `HMAC-SHA256` `verifier_mac` using volatile constant-time equality (`sse::ct_eq`), and runs before conditional preconditions (`If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`, `x-amz-copy-source-if-*`) so unauthorized callers cannot probe ETags or timestamps via `304`/`412`.
  - SSE-S3 per-object random 256-bit DEKs are wrapped at rest with AES-256-GCM (`aad = "awanfs-sse-s3-wrap-v2" || key_fp[8]`, #598; legacy v1 records used `aad = "awanfs-sse-s3-wrap-v1"`) under the primary operator-supplied master key in `--sse-master-key-file` / `AWANFS_SSE_MASTER_KEY_FILE` (zeroized on drop and redacted from `Debug` / logs / errors); v2 reads match `key_fp` before calling AES-GCM and refuse unknown fingerprints, requests needing SSE-S3 when no master key is configured fail closed with `501 NotImplemented`, and SSE-S3 reads with a mismatched or retired master key fail closed with `500 InternalError`.
  - SSE-KMS per-object random 256-bit DEKs are wrapped at rest with AES-256-GCM (`aad = "awanfs-sse-kms-wrap-v1" || key_id_len[2 LE] || key_id || ctx_len[2 LE] || ctx_json`) under named keys in `--sse-kms-keys-file` / `AWANFS_SSE_KMS_KEYS_FILE` (zeroized on drop and redacted from `Debug` / logs / errors); tampering `key_id` or `context_json` fails AEAD verification with `500 InternalError`, unknown key IDs on write fail closed with `400 KMS.NotFoundException`, and requests needing SSE-KMS without a configured key store fail closed with `501 NotImplemented`.
  - Cannot extract plaintext from caches or shared memory: encrypted plaintext (SSE-C, SSE-S3, and SSE-KMS, Decision 121-B Option A) never enters `payload_cache` or `single_flight`, and encrypted payloads never serve from volume or staging `mmap` slices.
  - Plaintext compression is skipped on encrypted objects (no CRIME/BREACH length leakage). Per-object `HKDF-SHA256` with random 128-bit `key_salt` derives an object-specific 256-bit DEK so reusing a customer key across objects does not accumulate GCM invocations under one key.
  - **Transport requirement (#543):** Requests carrying SSE-C headers (`x-amz-server-side-encryption-customer-*` or `x-amz-copy-source-server-side-encryption-customer-*`) on a plain-HTTP connection are refused with 400 `InvalidRequest` before any key is parsed or object is read or written. Over TLS (`--cert` / `--key`) SSE-C works directly. Deployments behind a TLS-terminating proxy or plain-HTTP conformance suites must pass `--allow-ssec-over-http` (`AWANFS_ALLOW_SSEC_OVER_HTTP=1`), which prints `SSE-C over plain HTTP: allowed` at startup; `--profile production` refuses `--allow-ssec-over-http` and plain HTTP.

## Runtime Protocol & Governance Hardening

- **SigV4 signed-vs-consumed parity (#882):** Every signed S3 request requires `host`, time header (`x-amz-date` or `date`), `x-amz-content-sha256` (header auth), and every present `x-amz-*` header in `SignedHeaders`, preventing PickBucket (`x-amz-copy-source` hijacking presigned PUTs) and unsigned control-header injection. Duplicate/conflicting `Authorization` parameters, stacked `x-amz-content-sha256` headers, and presigned `STREAMING-*` payload modes are rejected before handler invocation; all 19 control-plane and data-plane mutation paths verify `x-amz-content-sha256` digests (`sigv4_wire_mutation_test.rs`).
- **DNS-rebinding `Host`/`Origin` guard, no-store admin headers & strict ASCII `Upgrade`:** Admin endpoints under `/_awanfs/*` enforce loopback/IP-literal `Host`/`:authority` and same-origin `Origin` checks (`403 Forbidden`, bounded distinct-host refusal log `MAX_LOGGED_REFUSED_HOSTS = 64`), emit `Cache-Control: no-store, no-cache, must-revalidate, max-age=0`, and remain strictly non-waking (zero disk/hydration I/O). HTTP/1.1 connection handling disables protocol upgrades and rejects non-ASCII or stacked `Upgrade` headers (including Unicode Kelvin sign `U+212A` normalization bypasses).
- **Auth-before-hold & bounded waits:** `PostObject` enforces a zero-wait pre-auth budget (`10s` deadline), `s3`-only credential scope, and rejects duplicate conflicting form fields. `SingleFlight` uses a cancel-safe `LeaderGuard` governed by `fsm::single_flight_step` with a `30s` wait cap, and `DurableWait` bounds group-commit waits at `30s`.
- **Exhaustive bidirectional route/authz reflection:** S3 (`Operation` <-> `SPEC_TABLE`), Admin (`ADMIN_ROUTES` <-> `docs/admin-openapi.yaml`), and Cluster RPC (`CLUSTER_RPC_ROUTES`, default `ClusterRpcAuth::DenyAll`, fail-closed `403` on unlisted paths) are bidirectionally verified in CI (`v060_security_gates_test.rs`, `admin_openapi_test.rs`).
- **Clock-jump guard (`ClockGuard.tla`, #800):** Forward wall-clock jumps `> 900s` freeze lifecycle expiration and Object Lock `COMPLIANCE` release and emit `x-awanfs-clock-frozen: true` on `/_awanfs/health/ready`. `ClockGuard` caps `last_trusted_wall_ns` against monotonic anchor drift and preserves the same-boot anchor across recovery so neither slow-boil + cold-reboot nor freeze-bounce can ratchet compliance expiration forward.
- **Open owner-decision security item:** Cross-tenant `ListBuckets` scoping (`#881`) remains tracked under `needs-decision` pending owner sign-off.
