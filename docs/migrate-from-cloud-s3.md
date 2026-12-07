# Migrate from Cloud S3 (AWS S3, R2, B2, Spaces, Wasabi)

Move buckets, objects, metadata, encryption configuration, bucket policies, and lifecycle rules from hosted cloud S3 providers (`AWS S3`, `Cloudflare R2`, `Backblaze B2`, `DigitalOcean Spaces`, and `Wasabi`) into AwanFS with a zero-downtime two-phase cutover. Because AwanFS stores objects in its own append-only needle volumes (`FORMAT.md`), migration runs over the S3 HTTP/HTTPS API. For self-hosted S3 stores, see [Migrate from MinIO](migrate-from-minio.md) and [Migrate from Garage, SeaweedFS & RustFS](migrate-from-s3-stores.md).

Every command in the `cutover-phase1`, `cutover-phase2`, and `cutover-verify` blocks below is executed verbatim by [`scripts/verify_cloud_migration_cutover.sh`](../scripts/verify_cloud_migration_cutover.sh) in CI against a local S3 endpoint and AwanFS across initial bulk sync, mid-migration creates/overwrites/deletes, final delta sync, and parity verification.

## Provider differences at a glance

| Concern | AWS S3 | Cloudflare R2 | Backblaze B2 | DigitalOcean Spaces | Wasabi |
|---|---|---|---|---|---|
| Endpoint format | `https://s3.<region>.amazonaws.com` | `https://<account_id>.r2.cloudflarestorage.com` | `https://s3.<region>.backblazeb2.com` | `https://<region>.digitaloceanspaces.com` | `https://s3.<region>.wasabisys.com` |
| Region placeholder | `<region>` (e.g. `us-east-1`, `ap-southeast-1`) | `auto` | `<region>` (e.g. `us-west-004`, `eu-central-003`) | `<region>` (e.g. `nyc3`, `sgp1`, `fra1`) | `<region>` (e.g. `us-east-1`, `ap-northeast-1`) |
| `rclone` `provider` / addressing | `AWS` / virtual-hosted (`force_path_style = false`) | `Cloudflare` / path or virtual | `Other` / path-style (`force_path_style = true`) | `DigitalOcean` / virtual-hosted | `Wasabi` / virtual-hosted or path |
| Storage classes & archive restore | Must restore `GLACIER` / `DEEP_ARCHIVE` before sync; IA classes incur retrieval fees | `Standard` / `Infrequent Access` (no offline restore; IA retrieval fees apply) | Single active tier | Single active tier | Single active tier (minimum retention billing applies; see below) |
| Encryption remapping | Source decrypts `AES256` or `aws:kms` (needs `kms:Decrypt`); remap to AwanFS SSE-S3 or local SSE-KMS | Provider-managed at rest; remap to AwanFS SSE-S3 or SSE-KMS | SSE-B2 decrypts on GET; remap to AwanFS SSE-S3 or SSE-KMS | Provider-managed at rest; remap to AwanFS SSE-S3 or SSE-KMS | Provider-managed at rest; remap to AwanFS SSE-S3 or SSE-KMS |
| IAM & policy translation | Full IAM & bucket policies; strip `Condition`/`NotAction` in AwanFS `--config` user policies | Bucket-scoped API tokens (`no_check_bucket = true`); no AWS bucket policies | Application keys (`no_check_bucket = true` if scoped) | Spaces keys + canned ACLs; recreate access rules in AwanFS policies | IAM & bucket policies copy closely; update `Resource` ARNs if renaming |
| Egress & request cost notes | Per-GB internet egress + `LIST`/`GET` fees | Zero egress; `Class A`/`Class B` request fees | Free up to 3x stored volume/month, then per-GB | Pooled transfer quota, then per-GB overage | Free egress under fair-use; **90-day minimum storage duration** on deleted objects |

### Storage classes

AwanFS treats storage classes and lifecycle `Transition` actions as out of scope ([S3 Compatibility](s3-compatibility.md)): every object lives in AwanFS's single append-only volume tier.

- **Restore archived AWS S3 objects before Phase 1:** Objects in `GLACIER` or `DEEP_ARCHIVE` return `InvalidObjectState` on `GetObject` until restored with `aws s3api restore-object`. Run restores ahead of the bulk sync and confirm `Restore: ongoing-request="false"` before starting.
- **Do not pass `--s3-storage-class`:** Let `rclone` write to AwanFS's default `STANDARD` tier.
- **Strip `Transition` actions from lifecycle rules:** AwanFS supports `Expiration`, `NoncurrentVersionExpiration`, and `AbortIncompleteMultipartUpload`, and rejects `Transition` or `NoncurrentVersionTransition`. Filter out transition rules (and any provider-added top-level fields outside `Rules`) before calling `put-bucket-lifecycle-configuration`.

### KMS key remapping (SSE-S3 and SSE-KMS)

Cloud providers decrypt SSE-S3 (`AES256`) and SSE-KMS (`aws:kms`) objects transparently on `GetObject` as long as your migration credentials have decrypt permissions (on AWS S3, attach `kms:Decrypt` on the source CMK ARN alongside `s3:GetObject` and `s3:ListBucket`).

AwanFS does not call external cloud KMS endpoints over the network; remap cloud encryption to local AwanFS key files ([Operations](operations.md#encryption-keys-and-rotation)):

- **Remap to AwanFS SSE-S3 (`AES256`):** Start `awanfs` with `--sse-master-key-file /etc/awanfs/master.key` (mode `0600`) and enable bucket default `AES256` encryption on `$DST_BUCKET` (shown in Phase 1 below).
- **Remap AWS KMS CMK ARNs to AwanFS SSE-KMS (`aws:kms`):** Create a `0600` TOML key file mapping a local key ID to a 256-bit key (64 hex characters or 44 base64 characters) and start `awanfs` with `--sse-kms-keys-file /etc/awanfs/kms-keys.toml`:

  ```toml norun: SSE-KMS key file configuration snippet
  [keys]
  "prod-data-key" = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
  ```

  Then set the destination bucket's default encryption to reference the local key ID instead of the AWS ARN (`arn:aws:kms:<region>:<account>:key/<uuid>`):

  ```bash norun: requires live KMS-configured server and $DST_BUCKET (verified in cloud-migration-cutover.yml)
  aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-encryption --bucket "$DST_BUCKET" \
    --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"aws:kms","KMSMasterKeyID":"prod-data-key"}}]}'
  ```

### IAM and bucket policy rewrites

- **Bucket policies (`PutBucketPolicy`):** Standard AWS IAM bucket policy JSON transfers via `get-bucket-policy` / `put-bucket-policy`. If you rename the bucket (`$DST_BUCKET != $SRC_BUCKET`), rewrite every `Resource` ARN (`arn:aws:s3:::<SRC_BUCKET>/*` -> `arn:aws:s3:::<DST_BUCKET>/*`) before applying. Remove any AWS-specific `Condition` keys, VPC endpoint restrictions, or `kms:*` / `s3:RestoreObject` actions not applicable to AwanFS.
- **Per-user IAM policies (`--config awanfs.toml`):** Map cloud IAM users or R2/B2/Spaces scoped keys to `[[users]]` blocks in `awanfs.toml` ([Configuration](configuration.md#authentication-iam-users-and-production-profile)). AwanFS user policies support `Effect` (`Allow`/`Deny`), `Action`, and `Resource` with `*` and `?`, and **refuse** `Condition`, `Principal`, and `NotAction` at startup rather than silently ignoring them. Strip those three fields when translating IAM user policies into `awanfs.toml`.
- **Token-scoped providers (Cloudflare R2, Backblaze B2):** If your source API token cannot call account-wide `ListBuckets`, add `no_check_bucket = true` under `[cloud]` in `rclone.conf` so `rclone` skips bucket existence checks.

### Egress-safe sync flags

To avoid unnecessary cloud egress and API charges during migration:

- **Estimate first with `--dry-run`:** Run `rclone sync --dry-run --fast-list "cloud:$SRC_BUCKET" "awanfs:$DST_BUCKET"` to inspect object counts and bytes before pulling data across the internet.
- **Use `--fast-list`:** Uses `ListObjectsV2` pagination in bulk rather than one `LIST` request per prefix, cutting `LIST` API charges.
- **Use `--metadata` (`rclone >= 1.65`):** Preserves `Content-Type`, `Cache-Control`, and `x-amz-meta-*` user metadata on the first copy so you do not need a second metadata-fixing pass. (`rclone` reserves `tier`, `mtime`, and `btime` as system metadata names.)
- **Use `--delete-during` in Phase 2 only:** Never enable `--delete-*` if destination writes are already live, and avoid `--delete-during` in Phase 1 if you want extra safety before freeze; in Phase 2 (after freezing source writes), `--delete-during` deletes keys removed during Phase 1 without scanning twice or re-downloading unchanged objects.
- **Cap origin load and retries:** Add `--bwlimit <rate>` (for example `50M`), `--transfers 8 --checkers 16`, and `--retries 3 --low-level-retries 10` on large buckets so bulk transfer does not saturate production source bandwidth.

## Prerequisites

1. Start AwanFS with your destination SigV4 credentials and a `0600` master key file (or `--sse-kms-keys-file` if using `aws:kms`):

   ```bash norun: writes /etc/awanfs/master.key and starts blocking foreground server
   head -c 32 /dev/urandom | xxd -p -c 64 > /etc/awanfs/master.key
   chmod 600 /etc/awanfs/master.key
   AWANFS_ACCESS_KEY=awanfsadmin AWANFS_SECRET_KEY=awanfsadminsecret \
     awanfs --port 9000 --data-dir /var/lib/awanfs --sse-master-key-file /etc/awanfs/master.key
   ```

2. Install `aws` CLI v2 and `rclone >= 1.65`. Configure `rclone.conf` with a `[cloud]` remote matching your source provider and an `[awanfs]` remote:

   ```ini norun: rclone provider configuration snippets
   # Pick ONE [cloud] configuration matching your provider:

   # --- AWS S3 ---
   [cloud]
   type = s3
   provider = AWS
   access_key_id = <AWS_ACCESS_KEY_ID>
   secret_access_key = <AWS_SECRET_ACCESS_KEY>
   region = <region>
   endpoint = https://s3.<region>.amazonaws.com

   # --- Cloudflare R2 ---
   # [cloud]
   # type = s3
   # provider = Cloudflare
   # access_key_id = <R2_ACCESS_KEY_ID>
   # secret_access_key = <R2_SECRET_ACCESS_KEY>
   # region = auto
   # endpoint = https://<account_id>.r2.cloudflarestorage.com
   # no_check_bucket = true

   # --- Backblaze B2 ---
   # [cloud]
   # type = s3
   # provider = Other
   # access_key_id = <B2_KEY_ID>
   # secret_access_key = <B2_APPLICATION_KEY>
   # region = <region>
   # endpoint = https://s3.<region>.backblazeb2.com
   # force_path_style = true
   # no_check_bucket = true

   # --- DigitalOcean Spaces ---
   # [cloud]
   # type = s3
   # provider = DigitalOcean
   # access_key_id = <SPACES_KEY>
   # secret_access_key = <SPACES_SECRET>
   # region = <region>
   # endpoint = https://<region>.digitaloceanspaces.com

   # --- Wasabi ---
   # [cloud]
   # type = s3
   # provider = Wasabi
   # access_key_id = <WASABI_ACCESS_KEY>
   # secret_access_key = <WASABI_SECRET_KEY>
   # region = <region>
   # endpoint = https://s3.<region>.wasabisys.com

   [awanfs]
   type = s3
   provider = Other
   access_key_id = awanfsadmin
   secret_access_key = awanfsadminsecret
   endpoint = http://127.0.0.1:9000
   region = us-east-1
   force_path_style = true
   ```

3. Export connection variables for both source cloud S3 and destination AwanFS (keep `SRC_BUCKET` and `DST_BUCKET` identical when transferring bucket policies without ARN edits):

   ```bash norun: placeholder credentials for cloud S3 provider (verified in cloud-migration-cutover.yml)
   export SRC_ENDPOINT=https://s3.<region>.amazonaws.com
   export SRC_REGION=<region>
   export SRC_ACCESS_KEY_ID=<source-access-key>
   export SRC_SECRET_ACCESS_KEY=<source-secret-key>

   export AWANFS_ENDPOINT=http://127.0.0.1:9000
   export AWS_ACCESS_KEY_ID=awanfsadmin
   export AWS_SECRET_ACCESS_KEY=awanfsadminsecret
   export AWS_DEFAULT_REGION=us-east-1

   export SRC_BUCKET=my-prod-bucket
   export DST_BUCKET=my-prod-bucket
   export WORK_DIR=/tmp/awanfs-cloud-migration
   mkdir -p "$WORK_DIR"
   ```

## Two-phase cutover procedure

### Phase 1: Initial bulk sync (source writes remain active)

Create the destination bucket, enable versioning and SSE-S3 default encryption (or substitute the `aws:kms` encryption command above if remapping KMS keys), and run the initial bulk `rclone sync --metadata --fast-list` pass while production applications continue reading and writing against the cloud bucket. Repeat Phase 1 as many times as needed to shrink the final delta window.

<!-- awanfs:cutover-phase1:start -->
```bash norun: requires second source S3 server and rclone (verified in cloud-migration-cutover.yml)
aws --endpoint-url "$AWANFS_ENDPOINT" s3api create-bucket --bucket "$DST_BUCKET"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-versioning --bucket "$DST_BUCKET" --versioning-configuration Status=Enabled
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-encryption --bucket "$DST_BUCKET" --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
rclone sync --metadata --fast-list "cloud:$SRC_BUCKET" "awanfs:$DST_BUCKET"
```
<!-- awanfs:cutover-phase1:end -->

### Phase 2: Freeze source writes and run final delta sync

1. **Freeze writes on the source cloud bucket:** Put application writers in read-only mode or apply a temporary deny-write bucket/IAM policy (`Deny` on `s3:PutObject`, `s3:DeleteObject`, `s3:CreateMultipartUpload`, `s3:CompleteMultipartUpload`) on the cloud bucket while leaving `s3:GetObject` and `s3:ListBucket` allowed for the migration credentials.
2. **Run the final delta sync and transfer bucket policy/lifecycle rules:** `--delete-during` removes keys deleted from the source since Phase 1, and `--metadata` captures all new and overwritten objects with their updated headers and user metadata. (Omit the policy or lifecycle commands if your source provider or bucket does not use them, and strip any `Transition` rules first.)

<!-- awanfs:cutover-phase2:start -->
```bash norun: requires second source S3 server and rclone (verified in cloud-migration-cutover.yml)
rclone sync --metadata --delete-during --fast-list "cloud:$SRC_BUCKET" "awanfs:$DST_BUCKET"
AWS_ACCESS_KEY_ID="$SRC_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SRC_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SRC_REGION" aws --endpoint-url "$SRC_ENDPOINT" s3api get-bucket-policy --bucket "$SRC_BUCKET" --query Policy --output text > "${WORK_DIR:-.}/cloud-policy.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-policy --bucket "$DST_BUCKET" --policy "file://${WORK_DIR:-.}/cloud-policy.json"
AWS_ACCESS_KEY_ID="$SRC_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SRC_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SRC_REGION" aws --endpoint-url "$SRC_ENDPOINT" s3api get-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" --query '{Rules: Rules}' --output json > "${WORK_DIR:-.}/cloud-lifecycle.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-lifecycle-configuration --bucket "$DST_BUCKET" --lifecycle-configuration "file://${WORK_DIR:-.}/cloud-lifecycle.json"
```
<!-- awanfs:cutover-phase2:end -->

If your workload uses S3 object tags (`GetObjectTagging` / `PutObjectTagging`), copy them after the delta sync using the per-key `aws s3api` loop shown in [Migrate from MinIO](migrate-from-minio.md#migration-commands).

### Phase 3: Verify bytes, ETags, and metadata before switching traffic

Before changing any application endpoint or DNS record, verify that key sets match (including deleted keys removed on AwanFS), byte lengths match, single-part MD5 ETags match, and `Content-Type`, `Cache-Control`, and `x-amz-meta-*` user metadata match:

<!-- awanfs:cutover-verify:start -->
```bash norun: requires second source S3 server and rclone (verified in cloud-migration-cutover.yml)
rclone check --size-only --fast-list "cloud:$SRC_BUCKET" "awanfs:$DST_BUCKET"
AWS_ACCESS_KEY_ID="$SRC_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SRC_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SRC_REGION" aws --endpoint-url "$SRC_ENDPOINT" s3api list-objects-v2 --bucket "$SRC_BUCKET" --query 'Contents[].Key' --output text | tr '\t' '\n' | while IFS= read -r key; do \
  [ -n "$key" ] && [ "$key" != "None" ] || continue; \
  src_head=$(AWS_ACCESS_KEY_ID="$SRC_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SRC_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SRC_REGION" aws --endpoint-url "$SRC_ENDPOINT" s3api head-object --bucket "$SRC_BUCKET" --key "$key" --output json); \
  dst_head=$(aws --endpoint-url "$AWANFS_ENDPOINT" s3api head-object --bucket "$DST_BUCKET" --key "$key" --output json); \
  python3 -c 'import json, sys; s, d, k = json.loads(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3]; assert s["ContentLength"] == d["ContentLength"], k; assert "-" in s["ETag"] or s["ETag"] == d["ETag"], k; assert s.get("ContentType") == d.get("ContentType"), k; assert s.get("CacheControl") == d.get("CacheControl"), k; sm = {a.lower(): b for a, b in s.get("Metadata", {}).items()}; dm = {a.lower(): b for a, b in d.get("Metadata", {}).items()}; assert all(dm.get(a) == b for a, b in sm.items()), k' "$src_head" "$dst_head" "$key"; \
done
```
<!-- awanfs:cutover-verify:end -->

### Switch traffic

1. Confirm `GET ${AWANFS_ENDPOINT}/_awanfs/health/ready` returns `200`.
2. Point application `endpoint_url` settings ([Clients & SDKs](clients.md)) or load balancer / DNS targets to AwanFS with path-style addressing enabled (`force_path_style = true`).
3. Unfreeze application writes against AwanFS while keeping the cloud bucket intact and read-only for your rollback window.

## Rollback steps

- **Before switching traffic (Phase 1, 2, or 3 fails):** Stop the migration, remove any temporary deny-write policy on the source cloud bucket, and resume normal writes against the cloud provider. Nothing on the source bucket was modified.
- **After switching traffic to AwanFS:**
  1. Pause new writes on AwanFS (or put applications briefly in read-only mode) so no further divergence occurs.
  2. Back-sync objects written to AwanFS during the cutover window back to the source cloud bucket without deleting existing cloud history:
     ```bash norun: rollback command requiring second cloud S3 remote and rclone
     rclone copy --metadata --fast-list "awanfs:$DST_BUCKET" "cloud:$SRC_BUCKET"
     ```
  3. Switch application endpoints / DNS back to the cloud S3 endpoint and remove the temporary deny-write policy on the cloud bucket.
  4. Wait until your rollback window closes (and respect provider retention minimums such as Wasabi's 90-day minimum storage period) before deleting the source cloud bucket.
