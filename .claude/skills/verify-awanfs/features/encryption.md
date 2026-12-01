# Server-side encryption (#121)

## Sub-features
- **SSE-C (PR 1/3):** customer-supplied AES-256 keys (`x-amz-server-side-encryption-customer-algorithm: AES256`, `-key`, `-key-MD5`) across single-part `PutObject` (buffered & > 4 MiB streamed), `PostObject`, `GetObject` (full, byte-range touching only overlapped 64 KiB chunks, `?partNumber=N`), `HeadObject`, `GetObjectAttributes`, `CopyObject` (including key rotation and > 4 MiB streamed copy), `CreateMultipartUpload`, `UploadPart`, `UploadPartCopy`, and `CompleteMultipartUpload`.
- **SSE-S3 & bucket default encryption (PR 2/3):** `x-amz-server-side-encryption: AES256` and `PUT`/`GET`/`DELETE /?encryption` bucket default encryption using a 256-bit local master key (`--sse-master-key-file` / `AWANFS_SSE_MASTER_KEY_FILE`) to wrap per-object random DEKs (`TAG_SSE` mode 2, 76B), returning plaintext MD5 ETags and `501 NotImplemented` when no master key is configured.
- Encrypted objects use 64 KiB `AWE1` AES-256-GCM chunks, carry `TAG_SSE` (`0x0050`), skip zstd compression (Decision 71), and never cache plaintext in `payload_cache` (SSE-C and SSE-S3, Decision 121-B Option A).

## How to get to it (user POV)
- SSE-C: pass `--sse-customer-algorithm AES256 --sse-customer-key <base64> --sse-customer-key-md5 <md5>` to `aws s3api` commands; omit or send a wrong key to verify 400 refusal; supply `--copy-source-sse-customer-*` on `copy-object` to rotate keys.
- SSE-S3: start the server with `--sse-master-key-file <path>`, pass `--server-side-encryption AES256` on `put-object` or configure bucket default encryption with `aws s3api put-bucket-encryption` / `get-bucket-encryption` / `delete-bucket-encryption`.

## Driving it
`j_encryption` in `scripts/verify_drive.sh` verifies plain-HTTP 501 `NotImplemented` without a master key, single-part SSE-C PUT/GET/HEAD, missing/wrong key 400 refusal, ranged GET, `copy-object` key rotation, encrypted multipart upload, and SSE-S3 explicit & bucket-default PUT/GET/config CRUD end-to-end.

Source: `server/src/sse.rs`, `server/src/ops/encryption.rs`, `server/src/bucket_config.rs`, `server/src/attrs.rs`, `server/src/fsm.rs` (`upload_step`), `server/src/s3_api.rs`, `server/src/ops/object.rs`, `server/src/ops/multipart.rs`.
