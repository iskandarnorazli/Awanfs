# Migrate from MinIO

Move buckets, objects, metadata, tags, policies, versioning settings, lifecycle rules, and SSE-S3 encryption from MinIO to AwanFS over the S3 HTTP/HTTPS API. AwanFS uses its own append-only needle volumes (`FORMAT.md`), so migration runs over S3 rather than reading MinIO's disk directory directly.

Every command in the runnable migration block below is executed verbatim by [`scripts/verify_minio_migration.sh`](../scripts/verify_minio_migration.sh) in CI against a pinned MinIO server (`RELEASE.2025-09-07T16-13-09Z`) and AwanFS.

## What carries over cleanly

- **S3 object data and single-part ETags:** Plain objects and multipart objects (`> 5 MiB` parts) copy byte-for-byte. Single-part objects keep matching MD5 ETags; multipart ETags can differ if the sync tool chooses a different part size.
- **User metadata and HTTP headers:** `x-amz-meta-*` entries, `Content-Type`, and `Cache-Control` carry over when syncing with `rclone sync --metadata` (use `rclone` `>= 1.65`; older `1.60` builds had header-preservation bugs, and `rclone` reserves `tier`, `mtime`, and `btime` as system metadata names).
- **Object tags:** Key-value tags (`GetObjectTagging` / `PutObjectTagging`) are copied per object using `aws s3api`, because `rclone sync --metadata` copies object headers rather than S3 tag sets.
- **SigV4 credentials:** Point AwanFS at the same access key and secret key via `AWANFS_ACCESS_KEY` / `AWANFS_SECRET_KEY` or `--config awanfs.toml` ([Configuration](configuration.md)) so existing clients keep their credentials.
- **Bucket policies:** Standard AWS IAM policy JSON copies via `aws s3api get-bucket-policy` and `put-bucket-policy`. (If you rename the bucket during migration, update `Resource` ARNs in `policy.json` first.)
- **Bucket versioning (current objects only):** Enabling versioning on the destination bucket preserves versioning for future writes and copies the **current (latest non-deleted) version** of every live object.
- **Lifecycle rules:** Expiration and noncurrent-version expiration rules copy via `aws s3api get-bucket-lifecycle-configuration` and `put-bucket-lifecycle-configuration`. Storage-class `Transition` actions are out of scope in AwanFS ([S3 Compatibility](s3-compatibility.md)).
- **SSE-S3 encryption:** MinIO decrypts SSE-S3 (`AES256`) objects on read; AwanFS re-encrypts them at rest under its own `--sse-master-key-file` when bucket default encryption (`AES256`) is enabled on the destination bucket ([Operations](operations.md#encryption-keys-and-rotation)).

## What does NOT carry over

- **Historical object versions and delete markers:** Neither `rclone sync` nor `mc mirror` migrates non-current object versions or delete markers across S3 endpoints. Only the latest live version of each key moves.
- **Multi-node cluster state:** Single-node multi-drive JBOD + hybrid SIMD Reed-Solomon erasure coding (`--pool-dirs`, `#27`) is enabled in default release binaries; multi-node cross-host replication (`#799`, `#897`) is available via `--cluster` when built with the opt-in `--features cluster` Cargo feature.
- **MinIO web console and `mc admin`:** AwanFS has no web console or `mc admin` API. Use `/_awanfs/health/live`, `/_awanfs/health/ready`, `/_awanfs/scrub`, and `/_awanfs/metrics` instead ([Operations](operations.md#health-metrics-logs-and-traces)).
- **MinIO KES (Key Encryption Service):** Replace KES with `--sse-master-key-file` (for SSE-S3), `--sse-kms-keys-file` (for local SSE-KMS keys), or opt-in `--features kms-external` (`--sse-kms-provider kmip|helper-rpc`, `#899`) for external OASIS KMIP 2.1 or out-of-process Helper RPC KMS integration.
- **MinIO-specific extensions:** Bucket event notifications (`PutBucketNotification`), bucket replication (`PutBucketReplication`), S3 Select (`SelectObjectContent`), and `x-minio-*` headers return `501 NotImplemented` ([S3 Compatibility](s3-compatibility.md)).

## Prerequisites

1. Start AwanFS with matching SigV4 credentials and, if your source bucket uses SSE-S3, a `0600` master key file:

   ```bash norun: writes /etc/awanfs/master.key and starts blocking foreground server
   head -c 32 /dev/urandom | xxd -p -c 64 > /etc/awanfs/master.key
   chmod 600 /etc/awanfs/master.key
   AWANFS_ACCESS_KEY=minioadmin AWANFS_SECRET_KEY=minioadmin \
     awanfs --port 9000 --data-dir /var/lib/awanfs --sse-master-key-file /etc/awanfs/master.key
   ```

2. Configure `rclone` remotes (`rclone.conf`) for MinIO and AwanFS:

   ```ini norun: rclone configuration snippet
   [minio]
   type = s3
   provider = Minio
   access_key_id = minioadmin
   secret_access_key = minioadmin
   endpoint = http://127.0.0.1:9001
   region = us-east-1
   force_path_style = true

   [awanfs]
   type = s3
   provider = Other
   access_key_id = minioadmin
   secret_access_key = minioadmin
   endpoint = http://127.0.0.1:9000
   region = us-east-1
   force_path_style = true
   ```

3. Export your endpoints, credentials, and bucket names (keep `SRC_BUCKET` and `DST_BUCKET` identical when migrating bucket policies verbatim):

   ```bash norun: sets environment variables for two-server MinIO migration (verified in minio-migration.yml)
   export AWS_ACCESS_KEY_ID=minioadmin
   export AWS_SECRET_ACCESS_KEY=minioadmin
   export AWS_DEFAULT_REGION=us-east-1
   export MINIO_ENDPOINT=http://127.0.0.1:9001
   export AWANFS_ENDPOINT=http://127.0.0.1:9000
   export SRC_BUCKET=my-bucket
   export DST_BUCKET=my-bucket
   export WORK_DIR=/tmp/awanfs-migration
   mkdir -p "$WORK_DIR"
   ```

## Migration commands

Run the commands below to create the destination bucket, enable versioning and SSE-S3 default encryption, sync objects and metadata with `rclone sync --metadata`, copy object tag sets, and transfer the bucket policy and lifecycle rules (omit the policy or lifecycle commands if your source bucket does not have them):

<!-- awanfs:migrate-block:start -->
```bash norun: requires second MinIO server and rclone (verified in minio-migration.yml)
aws --endpoint-url "$AWANFS_ENDPOINT" s3api create-bucket --bucket "$DST_BUCKET"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-versioning --bucket "$DST_BUCKET" --versioning-configuration Status=Enabled
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-encryption --bucket "$DST_BUCKET" --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
rclone sync --metadata "minio:$SRC_BUCKET" "awanfs:$DST_BUCKET"
aws --endpoint-url "$MINIO_ENDPOINT" s3api list-objects-v2 --bucket "$SRC_BUCKET" --query 'Contents[].Key' --output text | tr '\t' '\n' | while IFS= read -r key; do \
  [ -n "$key" ] && [ "$key" != "None" ] || continue; \
  tags=$(aws --endpoint-url "$MINIO_ENDPOINT" s3api get-object-tagging --bucket "$SRC_BUCKET" --key "$key" --query 'TagSet' --output json); \
  if [ "$tags" != "[]" ] && [ -n "$tags" ]; then \
    aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-object-tagging --bucket "$DST_BUCKET" --key "$key" --tagging "{\"TagSet\":$tags}"; \
  fi; \
done
aws --endpoint-url "$MINIO_ENDPOINT" s3api get-bucket-policy --bucket "$SRC_BUCKET" --query Policy --output text > "${WORK_DIR:-.}/policy.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-policy --bucket "$DST_BUCKET" --policy "file://${WORK_DIR:-.}/policy.json"
aws --endpoint-url "$MINIO_ENDPOINT" s3api get-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" --output json > "${WORK_DIR:-.}/lifecycle.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-lifecycle-configuration --bucket "$DST_BUCKET" --lifecycle-configuration "file://${WORK_DIR:-.}/lifecycle.json"
```
<!-- awanfs:migrate-block:end -->

### Alternative: `mc mirror --preserve`

If you already use the MinIO Client (`mc`), you can replace `rclone sync --metadata` with `mc mirror --preserve`:

```bash norun: requires second MinIO server and mc
mc alias set minio "$MINIO_ENDPOINT" "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"
mc alias set awanfs "$AWANFS_ENDPOINT" "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"
mc mirror --preserve "minio/$SRC_BUCKET" "awanfs/$DST_BUCKET"
```

Verify object metadata (`x-amz-meta-*`, `Content-Type`, `Cache-Control`) and tags on your target `mc` build before cutover, as older `mc` releases omit tags or specific custom metadata headers during `mc mirror`. Like `rclone sync`, `mc mirror` copies only the latest version of each live object.

## Cutover checklist

1. **Pre-sync while MinIO is live:** Run the bulk `rclone sync --metadata` pass while applications still write to MinIO.
2. **Freeze writes on MinIO:** Put applications into read-only mode or pause writers so no new objects arrive during the final delta pass.
3. **Final delta sync:** Re-run `rclone sync --metadata "minio:$SRC_BUCKET" "awanfs:$DST_BUCKET"`, re-sync any updated object tags, and verify object counts, sizes, metadata, and policies match.
4. **Switch client endpoints:** Point application `endpoint_url` settings (see [Clients & SDKs](clients.md)) or DNS/load balancer targets to AwanFS (`http(s)://<host>:9000`) with path-style addressing enabled.
5. **Verify health and readiness:** Confirm `GET /_awanfs/health/ready` returns `200` and resume writes against AwanFS while keeping MinIO read-only as a rollback window.
