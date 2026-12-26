# Hybrid Post-Quantum TLS 1.3 and WORM Object-Lock Notary Receipts

AwanFS ships two strictly opt-in, pure-Rust post-quantum security features behind Cargo feature flags (`#900`):

- **`--features pq-tls`**: Hybrid TLS 1.3 key exchange (`X25519MLKEM768`, IANA `0x11EC`, NIST FIPS 203 ML-KEM-768 + X25519) over the existing `rustls` `ring` CryptoProvider, with zero C/C++ or AWS-LC toolchain dependencies.
- **`--features worm-notary`**: Detached hybrid Ed25519 + NIST FIPS 204 ML-DSA-65 cryptographic receipts for S3 Object Lock `COMPLIANCE` writes and sealed volume Merkle roots, stored strictly outside `AWN3` volumes (`FORMAT_VERSION == 3` unchanged).

Default builds compile neither `ml-kem` nor `ml-dsa` and preserve identical wire behavior and binary size. Passing `--pq-tls`, `--require-pq-tls`, `--worm-notary-key`, `notary-keygen`, or `verify-receipt` to a default build exits with status `2` and explains which `--features` flag to enable.

---

## Building with Post-Quantum Features

Build either feature independently or both together:

```bash norun: builds awanfs from source with optional PQC cargo features
cargo build --locked --release --features pq-tls,worm-notary --manifest-path server/Cargo.toml
```

Both features are pure Rust (`#![forbid(unsafe_code)]`) and cross-compile statically on `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-pc-windows-msvc`, and macOS.

---

## Hybrid Post-Quantum TLS 1.3 (`--pq-tls` / `--require-pq-tls`)

AwanFS implements `X25519MLKEM768` (`0x11EC`) following `draft-ietf-tls-ecdhe-mlkem` / RFC 9935:

- Client key share (`1216` bytes): `ek_mlkem768 (1184 B) || pk_x25519 (32 B)`
- Server key share (`1120` bytes): `ct_mlkem768 (1088 B) || pk_x25519 (32 B)`
- Shared secret (`64` bytes): `ss_mlkem768 (32 B) || ss_x25519 (32 B)`

### Transition mode (`--pq-tls` / `AWANFS_PQ_TLS=1`)

Prefers `X25519MLKEM768` for PQ-capable clients while falling back cleanly to classical `X25519` / `secp256r1` / `secp384r1` for legacy clients:

```bash norun: blocking foreground server command with hybrid PQ TLS enabled
awanfs --cert /etc/awanfs/cert.pem --key /etc/awanfs/key.pem --pq-tls --data-dir /var/lib/awanfs
```

### Strict mode (`--require-pq-tls` / `AWANFS_REQUIRE_PQ_TLS=1`)

Requires TLS 1.3 with `X25519MLKEM768` exclusively and disables TLS 1.3 session tickets and server-side PSK resumption so every connection executes a fresh hybrid key exchange. When `--admin-listen` is configured alongside `--pq-tls` or `--require-pq-tls`, the admin listener also terminates TLS with the same policy, and `awanfs status` automatically negotiates `X25519MLKEM768`:

```bash norun: blocking foreground server command enforcing strict PQ TLS
awanfs \
  --cert /etc/awanfs/cert.pem \
  --key /etc/awanfs/key.pem \
  --require-pq-tls \
  --admin-listen 127.0.0.1:9001 \
  --data-dir /var/lib/awanfs
```

Monitor negotiated key exchange groups and strict-mode rejections via `/_awanfs/metrics`:

- `awanfs_tls_handshakes_total{kx_group="X25519MLKEM768|X25519|secp256r1|secp384r1|none|other"}`
- `awanfs_tls_pq_rejected_total`

---

## Detached Hybrid WORM Object-Lock Notary (`--worm-notary-key`)

When `--worm-notary-key <PATH>` (or `AWANFS_WORM_NOTARY_KEY`) is configured with a single `--data-dir`, AwanFS signs and durably persists a detached JSON receipt under `<data-dir>/notary/` for every committed `COMPLIANCE` Object-Lock write (`PutObject`, `PostObject`, `CopyObject`, `CompleteMultipartUpload`, `PutObjectRetention`, and `PutObjectLegalHold` on a `COMPLIANCE` object). `GOVERNANCE` and unlocked objects are unaffected.

### 1. Generate a notary keypair

```bash norun: writes local hybrid Ed25519 and ML-DSA-65 notary keypair files
awanfs notary-keygen \
  --out-private /etc/awanfs/notary.key.json \
  --out-public /etc/awanfs/notary.pub.json
```

The private key JSON is written atomically with mode `0600` on Unix (startup refuses keys readable by group/other with exit `2`). Keep the public key JSON offline or fetch it at runtime from `GET /_awanfs/notary/pubkey`.

### 2. Start the server with `--worm-notary-key`

```bash norun: blocking foreground server command with WORM notary enabled
awanfs \
  --data-dir /var/lib/awanfs \
  --worm-notary-key /etc/awanfs/notary.key.json
```

Notarized writes return three additive response headers without modifying S3 XML bodies:

- `x-awanfs-notary-receipt-id`: 64-lowercase-hex SHA-256 of the canonical binary preimage
- `x-awanfs-notary-key-id`: 16-lowercase-hex fingerprint of the active hybrid public key pair
- `x-awanfs-notary-alg`: `ed25519+ml-dsa-65`

### 3. Retrieve receipts and public keys

- **Active public key (admin endpoint):** `GET /_awanfs/notary/pubkey` returns `200 OK` JSON (`{"configured":false}` when unconfigured or compiled without `worm-notary`, or `{"configured":true,"schema_version":1,"alg_suite":"ed25519+ml-dsa-65",...}` when active) with `Cache-Control: no-store`.
- **Per-object receipt (S3 subresource):** `GET /{bucket}/{key}?notary-receipt[&versionId=<vid>]` requires `s3:GetObject` (or `s3:GetObjectVersion` when `versionId` is supplied) and returns the exact stored `.receipt.json` bytes. Non-GET methods return `405 MethodNotAllowed`; delete markers return `405 MethodNotAllowed` with `x-amz-delete-marker: true`; objects without a receipt return `404 NoSuchNotaryReceipt`.

### 4. Verify offline (air-gapped)

Both object receipts and rolled/sealed volume Merkle-root receipts (`<data-dir>/notary/volumes/volume_<id:04>.receipt.json`, using RFC 6962 §2.1 `MTH` over sorted 32-byte `receipt_id`s) verify completely offline with zero running server:

```bash norun: offline receipt verification against downloaded object and public key
awanfs verify-receipt \
  --receipt /path/to/object.receipt.json \
  --pubkey /etc/awanfs/notary.pub.json \
  --object /path/to/downloaded-object.bin \
  --bucket regulated-ledger \
  --key 2026/12/tx-001.parquet \
  --version-id 18f490d4d47b7e01 \
  --min-retain-until 2031-12-25T00:00:00Z \
  --volume-id 1 \
  --json
```

Exit codes: `0` = valid (`"reason_code":"OK"`), `1` = cryptographic, schema, frozen-clock, or claim verification failure (`ERR_ED25519_INVALID`, `ERR_MLDSA65_INVALID`, `ERR_RECEIPT_ID_MISMATCH`, `ERR_CLOCK_FROZEN`, `ERR_PAYLOAD_SHA256_MISMATCH`, `ERR_RETENTION_TOO_SHORT`, `ERR_BUCKET_MISMATCH`, `ERR_KEY_MISMATCH`, `ERR_VERSION_MISMATCH`, `ERR_VOLUME_MISMATCH`, `ERR_PUBKEY_MISMATCH`, `ERR_RECEIPT_SCHEMA`), `2` = CLI/I/O/feature error (`ERR_CLI_ARGS`, `ERR_IO`, `ERR_FEATURE_DISABLED`).

### Fail-closed invariants

- **`ClockGuardFrozen` (`503`):** If `ClockGuard` freezes due to a forward wall-clock jump, all notarized `COMPLIANCE` writes (including in-flight streamed uploads re-checked under the per-key lock before finalizing the needle) and `sealed_volume_root` issuance fail closed. Deferred volume roots automatically backfill once the clock recovers (`awanfs_notary_pending_volume_roots`).
- **SSE-C objects:** SSE-C objects written with `COMPLIANCE` at PUT time are notarized using their plaintext SHA-256 and can extend retention via `PutObjectRetention` without re-supplying the customer key. Post-hoc `PutObjectRetention` upgrades to `COMPLIANCE` on previously un-notarized SSE-C objects fail closed with `400 InvalidRequest`.
- **Post-commit persistence errors:** If a detached receipt cannot be written after a `COMPLIANCE` needle commits (for example on `ENOSPC`), AwanFS returns `500 InternalError`, increments `awanfs_notary_unattested_compliance_total`, logs an `ERROR`, and refuses to issue a `sealed_volume_root` receipt for that volume.
