# Migrate from Garage, SeaweedFS, and RustFS

Move buckets, objects, metadata, and supported bucket configurations from Garage, SeaweedFS, and RustFS into AwanFS over the S3 HTTP/HTTPS API. Because AwanFS stores objects in its own append-only needle volumes (`FORMAT.md`), migration runs over S3 rather than reading another store's data directory directly. If you are migrating from MinIO, see [Migrate from MinIO](migrate-from-minio.md).

Every command in the per-store runnable blocks below is executed verbatim by [`scripts/verify_store_migrations.sh`](../scripts/verify_store_migrations.sh) in CI against pinned `Garage v2.5.0`, `SeaweedFS 4.54`, `RustFS 1.0.5`, and AwanFS.

## Support matrix across source stores

| Property | Garage (`v2.5.0`) | SeaweedFS (`4.54`) | RustFS (`1.0.5`) |
|---|---|---|---|
| Plain objects and 20 MiB+ multipart objects | Carries over | Carries over | Carries over |
| Single-part MD5 ETags | Carries over | Carries over | Carries over |
| `x-amz-meta-*`, `Content-Type`, `Cache-Control` | Carries over (`rclone sync --metadata`) | Carries over (`rclone sync --metadata`) | Carries over (`rclone sync --metadata`) |
| Object tags (`GetObjectTagging` / `PutObjectTagging`) | Not supported by source | Carries over (copied via `aws s3api`) | Carries over (copied via `aws s3api`) |
| Bucket policy (`GetBucketPolicy` / `PutBucketPolicy`) | Not supported by source (uses per-key ACLs) | Carries over (copied via `aws s3api`) | Carries over (copied via `aws s3api`) |
| Lifecycle rules (`Expiration`, `AbortIncompleteMultipartUpload`) | Carries over (copied via `aws s3api`) | Carries over (copied via `aws s3api`) | Carries over (copied via `aws s3api`) |
| Bucket versioning (latest live object only) | Not supported by source | Carries over (latest live version only) | Carries over (latest live version only) |
| Historical versions and delete markers | N/A | Do not carry over | Do not carry over |

## Prerequisites

1. Start AwanFS with your destination SigV4 credentials ([Configuration](configuration.md)):

   ```bash norun: starts blocking foreground server against /var/lib/awanfs
   AWANFS_ACCESS_KEY=awanfsadmin AWANFS_SECRET_KEY=awanfsadminsecret \
     awanfs --port 9000 --data-dir /var/lib/awanfs
   ```

2. Install `aws` CLI v2 and `rclone >= 1.65` (older `1.60` builds dropped headers on `--metadata`; `rclone` reserves `tier`, `mtime`, and `btime` as system metadata names). Configure `rclone.conf` for your source store and AwanFS:

   ```ini norun: rclone configuration snippet for Garage, SeaweedFS, RustFS, and AwanFS
   [garage]
   type = s3
   provider = Other
   access_key_id = GK...
   secret_access_key = ...
   endpoint = http://127.0.0.1:3900
   region = garage
   force_path_style = true

   [seaweedfs]
   type = s3
   provider = Other
   access_key_id = seaweedadmin
   secret_access_key = seaweedadminsecret
   endpoint = http://127.0.0.1:8333
   region = us-east-1
   force_path_style = true

   [rustfs]
   type = s3
   provider = Other
   access_key_id = rustfsadmin
   secret_access_key = rustfsadminsecret
   endpoint = http://127.0.0.1:9000
   region = us-east-1
   force_path_style = true

   [awanfs]
   type = s3
   provider = Other
   access_key_id = awanfsadmin
   secret_access_key = awanfsadminsecret
   endpoint = http://127.0.0.1:9100
   region = us-east-1
   force_path_style = true
   ```

3. Export your destination AwanFS settings and working directory:

   ```bash norun: sets environment variables for two-server store migration (verified in store-migrations.yml)
   export AWS_ACCESS_KEY_ID=awanfsadmin
   export AWS_SECRET_ACCESS_KEY=awanfsadminsecret
   export AWS_DEFAULT_REGION=us-east-1
   export AWANFS_ENDPOINT=http://127.0.0.1:9100
   export SRC_BUCKET=my-bucket
   export DST_BUCKET=my-bucket
   export WORK_DIR=/tmp/awanfs-store-migration
   mkdir -p "$WORK_DIR"
   ```

---

## Migrate from Garage (`v2.5.0`)

### What carries over

- **Objects and single-part ETags:** Plain objects and multipart objects (`> 5 MiB` parts) copy byte-for-byte. Single-part objects keep matching MD5 ETags; multipart ETags can differ if `rclone` uses a different part size.
- **User metadata and HTTP headers:** `x-amz-meta-*`, `Content-Type`, and `Cache-Control` carry over via `rclone sync --metadata`.
- **Basic lifecycle rules:** Garage supports S3 `Expiration` and `AbortIncompleteMultipartUpload` rules using `<Filter><Prefix>...</Prefix></Filter>`. Export and import them with `aws s3api`.

### What does not carry over and Garage quirks

- **Region mismatch (`garage` vs `us-east-1`):** Garage defaults to `s3_region = "garage"` in `garage.toml`, not `us-east-1`. Set `region = garage` in `rclone.conf` and pass `AWS_DEFAULT_REGION="$GARAGE_REGION"` to `aws` calls targeting Garage, or SigV4 requests fail with `AuthorizationHeaderMalformed`.
- **`GK...` keys and per-bucket permissions (no S3 bucket policies):** Garage access keys must be created with `garage key create` (prefix `GK...`), and bucket access is granted via `garage bucket allow <bucket> --read --write --key <key>`. `GetBucketPolicy` and `PutBucketPolicy` are not implemented. Translate per-key permissions into AwanFS IAM policies or bucket policies ([Operations](operations.md)) after migration.
- **Bucket creation via S3 API disabled by default:** Garage requires `garage bucket create` (or `--default-bucket` on `--single-node`) unless explicitly enabled via its admin/website config. Create the destination bucket on AwanFS with `aws s3api create-bucket`.
- **No object tagging or bucket versioning:** Garage `v2.5.0` returns `501 NotImplemented` for `PutObjectTagging` / `GetObjectTagging` and returns a disabled stub for `GetBucketVersioning` (`PutBucketVersioning` is unsupported). There are no tags or object versions to migrate.
- **No SSE-S3:** Garage does not encrypt objects with S3 `AES256`. Enable bucket default encryption on AwanFS separately if needed.

### Garage migration commands

Export Garage connection variables before running the block:

```bash norun: placeholder credentials for Garage server (verified in store-migrations.yml)
export GARAGE_ENDPOINT=http://127.0.0.1:3900
export GARAGE_REGION=garage
export GARAGE_ACCESS_KEY_ID=GK...
export GARAGE_SECRET_ACCESS_KEY=...
```

<!-- awanfs:migrate-garage:start -->
```bash norun: requires live Garage server and rclone (verified in store-migrations.yml)
aws --endpoint-url "$AWANFS_ENDPOINT" s3api create-bucket --bucket "$DST_BUCKET"
rclone sync --metadata "garage:$SRC_BUCKET" "awanfs:$DST_BUCKET"
AWS_ACCESS_KEY_ID="$GARAGE_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$GARAGE_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$GARAGE_REGION" aws --endpoint-url "$GARAGE_ENDPOINT" s3api get-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" --output json > "${WORK_DIR:-.}/garage-lifecycle.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-lifecycle-configuration --bucket "$DST_BUCKET" --lifecycle-configuration "file://${WORK_DIR:-.}/garage-lifecycle.json"
```
<!-- awanfs:migrate-garage:end -->

Omit the lifecycle commands if your source Garage bucket has no lifecycle rules configured.

---

## Migrate from SeaweedFS (`4.54`)

### What carries over

- **Objects and single-part ETags:** Plain and multipart (`> 5 MiB` parts) objects copy byte-for-byte, keeping single-part MD5 ETags.
- **User metadata and HTTP headers:** `x-amz-meta-*`, `Content-Type`, and `Cache-Control` carry over with `rclone sync --metadata`.
- **Object tags:** Key-value tags (`GetObjectTagging` / `PutObjectTagging`) carry over via the per-key `aws s3api` loop below.
- **Bucket policy and lifecycle rules:** Standard bucket policy JSON and lifecycle expiration rules copy via `aws s3api` (omit those commands if unused).
- **Bucket versioning (current objects only):** Enabling versioning on the destination AwanFS bucket preserves versioning for new writes and copies the latest live object per key.

### What does not carry over and SeaweedFS quirks

- **Historical versions and delete markers:** `rclone sync` copies only the current live version of each key; non-current versions and delete markers stay behind in SeaweedFS.
- **Anonymous mode vs IAM config (`weed mini` / `weed s3`):** Without `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` or `-s3.config`, SeaweedFS S3 runs with anonymous access and accepts unsigned requests. When credentials are set at startup (or via `-s3.config`), SigV4 clients must match those keys.
- **Filer-backed storage layout and TTL:** SeaweedFS maps S3 prefixes to filer directories and often uses filer path TTLs instead of S3 XML lifecycle rules. Filer TTL settings do not export via `get-bucket-lifecycle-configuration` and must be recreated as S3 lifecycle rules on AwanFS.
- **Lifecycle export includes `TransitionDefaultMinimumObjectSize`:** SeaweedFS `4.54` includes `TransitionDefaultMinimumObjectSize` in `get-bucket-lifecycle-configuration` responses, which causes `aws s3api put-bucket-lifecycle-configuration` to fail client-side parameter validation (`Unknown parameter in LifecycleConfiguration: "TransitionDefaultMinimumObjectSize", must be one of: Rules`). Filter the export with `--query '{Rules: Rules}'` before importing into AwanFS.
- **Multi-port topology (`weed mini`):** A standalone `weed mini` process opens 10+ ports (S3, master, volume, filer, admin, gRPC). Point migration tools solely at the S3 HTTP port (default `8333`).

### SeaweedFS migration commands

Export SeaweedFS connection variables before running the block:

```bash norun: sets environment variables for SeaweedFS migration (verified in store-migrations.yml)
export SEAWEEDFS_ENDPOINT=http://127.0.0.1:8333
export SEAWEEDFS_REGION=us-east-1
export SEAWEEDFS_ACCESS_KEY_ID=seaweedadmin
export SEAWEEDFS_SECRET_ACCESS_KEY=seaweedadminsecret
```

<!-- awanfs:migrate-seaweedfs:start -->
```bash norun: requires live SeaweedFS server and rclone (verified in store-migrations.yml)
aws --endpoint-url "$AWANFS_ENDPOINT" s3api create-bucket --bucket "$DST_BUCKET"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-versioning --bucket "$DST_BUCKET" --versioning-configuration Status=Enabled
rclone sync --metadata "seaweedfs:$SRC_BUCKET" "awanfs:$DST_BUCKET"
AWS_ACCESS_KEY_ID="$SEAWEEDFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SEAWEEDFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SEAWEEDFS_REGION" aws --endpoint-url "$SEAWEEDFS_ENDPOINT" s3api list-objects-v2 --bucket "$SRC_BUCKET" --query 'Contents[].Key' --output text | tr '\t' '\n' | while IFS= read -r key; do \
  [ -n "$key" ] && [ "$key" != "None" ] || continue; \
  tags=$(AWS_ACCESS_KEY_ID="$SEAWEEDFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SEAWEEDFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SEAWEEDFS_REGION" aws --endpoint-url "$SEAWEEDFS_ENDPOINT" s3api get-object-tagging --bucket "$SRC_BUCKET" --key "$key" --query 'TagSet' --output json); \
  if [ "$tags" != "[]" ] && [ -n "$tags" ]; then \
    aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-object-tagging --bucket "$DST_BUCKET" --key "$key" --tagging "{\"TagSet\":$tags}"; \
  fi; \
done
AWS_ACCESS_KEY_ID="$SEAWEEDFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SEAWEEDFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SEAWEEDFS_REGION" aws --endpoint-url "$SEAWEEDFS_ENDPOINT" s3api get-bucket-policy --bucket "$SRC_BUCKET" --query Policy --output text > "${WORK_DIR:-.}/seaweedfs-policy.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-policy --bucket "$DST_BUCKET" --policy "file://${WORK_DIR:-.}/seaweedfs-policy.json"
AWS_ACCESS_KEY_ID="$SEAWEEDFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$SEAWEEDFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$SEAWEEDFS_REGION" aws --endpoint-url "$SEAWEEDFS_ENDPOINT" s3api get-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" --query '{Rules: Rules}' --output json > "${WORK_DIR:-.}/seaweedfs-lifecycle.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-lifecycle-configuration --bucket "$DST_BUCKET" --lifecycle-configuration "file://${WORK_DIR:-.}/seaweedfs-lifecycle.json"
```
<!-- awanfs:migrate-seaweedfs:end -->

---

## Migrate from RustFS (`1.0.5`)

### What carries over

- **Objects and single-part ETags:** Plain and multipart (`> 5 MiB` parts) objects copy byte-for-byte with matching single-part MD5 ETags.
- **User metadata and HTTP headers:** `x-amz-meta-*`, `Content-Type`, and `Cache-Control` carry over via `rclone sync --metadata`.
- **Object tags:** Key-value tags carry over via the `aws s3api` loop below.
- **Bucket policy and lifecycle rules:** IAM bucket policy JSON and lifecycle expiration rules copy via `aws s3api` (update `Resource` ARNs in `rustfs-policy.json` if renaming the bucket).
- **Bucket versioning (current objects only):** Enabling versioning on AwanFS tracks future versions while copying the current live version of each object.

### What does not carry over and RustFS quirks

- **Historical versions and delete markers:** `rclone sync` copies only the latest live version of each object.
- **Port `9000` / `9001` overlap when running side-by-side:** RustFS defaults to `:9000` (S3) and `:9001` (console). Start AwanFS on a separate port (such as `:9100`) during live migration before cutting over `:9000`.
- **Minimum part size and inline metadata limits:** Standard S3 multipart (`>= 5 MiB` parts except the final part) transfers normally. Do not rely on RustFS-specific console settings or ILM tier transitions; AwanFS rejects storage-class `Transition` actions ([S3 Compatibility](s3-compatibility.md)).

### RustFS migration commands

Export RustFS connection variables before running the block:

```bash norun: sets environment variables for RustFS migration (verified in store-migrations.yml)
export RUSTFS_ENDPOINT=http://127.0.0.1:9000
export RUSTFS_REGION=us-east-1
export RUSTFS_ACCESS_KEY_ID=rustfsadmin
export RUSTFS_SECRET_ACCESS_KEY=rustfsadminsecret
```

<!-- awanfs:migrate-rustfs:start -->
```bash norun: requires live RustFS server and rclone (verified in store-migrations.yml)
aws --endpoint-url "$AWANFS_ENDPOINT" s3api create-bucket --bucket "$DST_BUCKET"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-versioning --bucket "$DST_BUCKET" --versioning-configuration Status=Enabled
rclone sync --metadata "rustfs:$SRC_BUCKET" "awanfs:$DST_BUCKET"
AWS_ACCESS_KEY_ID="$RUSTFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$RUSTFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$RUSTFS_REGION" aws --endpoint-url "$RUSTFS_ENDPOINT" s3api list-objects-v2 --bucket "$SRC_BUCKET" --query 'Contents[].Key' --output text | tr '\t' '\n' | while IFS= read -r key; do \
  [ -n "$key" ] && [ "$key" != "None" ] || continue; \
  tags=$(AWS_ACCESS_KEY_ID="$RUSTFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$RUSTFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$RUSTFS_REGION" aws --endpoint-url "$RUSTFS_ENDPOINT" s3api get-object-tagging --bucket "$SRC_BUCKET" --key "$key" --query 'TagSet' --output json); \
  if [ "$tags" != "[]" ] && [ -n "$tags" ]; then \
    aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-object-tagging --bucket "$DST_BUCKET" --key "$key" --tagging "{\"TagSet\":$tags}"; \
  fi; \
done
AWS_ACCESS_KEY_ID="$RUSTFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$RUSTFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$RUSTFS_REGION" aws --endpoint-url "$RUSTFS_ENDPOINT" s3api get-bucket-policy --bucket "$SRC_BUCKET" --query Policy --output text > "${WORK_DIR:-.}/rustfs-policy.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-policy --bucket "$DST_BUCKET" --policy "file://${WORK_DIR:-.}/rustfs-policy.json"
AWS_ACCESS_KEY_ID="$RUSTFS_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$RUSTFS_SECRET_ACCESS_KEY" AWS_DEFAULT_REGION="$RUSTFS_REGION" aws --endpoint-url "$RUSTFS_ENDPOINT" s3api get-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" --output json > "${WORK_DIR:-.}/rustfs-lifecycle.json"
aws --endpoint-url "$AWANFS_ENDPOINT" s3api put-bucket-lifecycle-configuration --bucket "$DST_BUCKET" --lifecycle-configuration "file://${WORK_DIR:-.}/rustfs-lifecycle.json"
```
<!-- awanfs:migrate-rustfs:end -->

---

## Cutover checklist

1. **Pre-sync while the source store is live:** Run `rclone sync --metadata` while applications still write to Garage, SeaweedFS, or RustFS.
2. **Freeze source writes:** Put applications in read-only mode or pause writers before the final pass.
3. **Final delta sync:** Re-run the store's migration block so new/updated objects, tags, policies, and lifecycle rules match.
4. **Switch client endpoints:** Point application `endpoint_url` settings ([Clients & SDKs](clients.md)) or load balancer targets to AwanFS with path-style addressing enabled (`us-east-1` region if migrating from Garage's `garage` region).
5. **Verify readiness:** Confirm `GET /_awanfs/health/ready` returns `200` and resume writes while keeping the old store read-only as a rollback window.
