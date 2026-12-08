# Configure Bucket Lifecycle Rules

Author S3 bucket lifecycle policies to expire objects, prune noncurrent versions, and abort stale multipart uploads automatically, then apply and verify them with `aws s3api`.

## 1. Supported Rule Elements

AwanFS implements S3 `PutBucketLifecycleConfiguration`, `GetBucketLifecycleConfiguration`, and `DeleteBucketLifecycle` (persisted in `buckets.manifest`). Each rule supports:

- **Filters (`Filter` or legacy `Prefix`):**
  - Empty `<Filter/>` (applies to every key in the bucket).
  - Single predicate inside `Filter`: `Prefix`, `Tag` (`Key` and `Value`), `ObjectSizeGreaterThan`, or `ObjectSizeLessThan`.
  - Combined predicates inside `Filter.And` (`Prefix`, multiple `Tag` entries, `ObjectSizeGreaterThan`, `ObjectSizeLessThan`).
  - Legacy top-level `Prefix` directly under a rule (cannot be combined with `Filter` in the same rule).
- **Actions:**
  - `Expiration`: `Days` (positive integer), `Date` (ISO-8601 midnight UTC timestamp, e.g. `2026-12-31T00:00:00Z`), or `ExpiredObjectDeleteMarker` (`true`/`false` on versioned buckets).
  - `NoncurrentVersionExpiration`: `NoncurrentDays` and optional `NewerNoncurrentVersions` (keeps the newest `N` noncurrent versions).
  - `AbortIncompleteMultipartUpload`: `DaysAfterInitiation` (positive integer).
- **Storage class transitions (`Transition`, `NoncurrentVersionTransition`):**
  - AwanFS stores every object in a single append-only volume tier (`storage-classes` is out of scope per `#162`). `Transition` and `NoncurrentVersionTransition` elements are parsed and returned by `GetBucketLifecycleConfiguration` for client compatibility, but the background sweep takes no transition action. Omit transition rules when writing new policies.

## 2. Author `lifecycle.json`

Save the following policy as `lifecycle.json` to expire `logs/` objects tagged `tier=ephemeral` after 30 days, delete noncurrent versions older than 14 days (retaining at most 3 noncurrent versions), and abort incomplete multipart uploads after 7 days:

```json norun: reference lifecycle.json payload applied in the runnable examples below
{
  "Rules": [
    {
      "ID": "expire-ephemeral-logs",
      "Status": "Enabled",
      "Filter": {
        "And": {
          "Prefix": "logs/",
          "Tags": [
            {
              "Key": "tier",
              "Value": "ephemeral"
            }
          ]
        }
      },
      "Expiration": {
        "Days": 30
      }
    },
    {
      "ID": "prune-old-versions-and-uploads",
      "Status": "Enabled",
      "Filter": {
        "Prefix": ""
      },
      "NoncurrentVersionExpiration": {
        "NoncurrentDays": 14,
        "NewerNoncurrentVersions": 3
      },
      "AbortIncompleteMultipartUpload": {
        "DaysAfterInitiation": 7
      }
    }
  ]
}
```

## 3. Understand the Sweep Schedule and Test Flag

The lifecycle sweep runs every `1/24` of a lifecycle day, clamped between `500 ms` and `1 h`. With the default `86400` seconds per day, the sweep runs **hourly**, so an object can outlive its expiration boundary by up to one hour (each pass costs ~2.8 s of CPU per million objects under active rules).

For automated tests only, `--lifecycle-day-seconds <n>` shortens a lifecycle day (down to a `500 ms` sweep period when `n <= 12`). When `--lifecycle-day-seconds` is set, the server logs a startup warning; do not pass it in production.

## 4. Apply, Read Back, and Remove Lifecycle Rules

Set `<endpoint>` to `http://127.0.0.1:9000` (or your server URL) when creating the bucket and applying lifecycle rules.

### Linux (bash)

```bash run id=howto-lifecycle-linux needs=server os=linux
export AWS_ACCESS_KEY_ID=s3admin
export AWS_SECRET_ACCESS_KEY=s3secret
export AWS_DEFAULT_REGION=us-east-1

cat <<'EOF' > lifecycle.json
{
  "Rules": [
    {
      "ID": "expire-ephemeral-logs",
      "Status": "Enabled",
      "Filter": {
        "And": {
          "Prefix": "logs/",
          "Tags": [
            {
              "Key": "tier",
              "Value": "ephemeral"
            }
          ]
        }
      },
      "Expiration": {
        "Days": 30
      }
    },
    {
      "ID": "prune-old-versions-and-uploads",
      "Status": "Enabled",
      "Filter": {
        "Prefix": ""
      },
      "NoncurrentVersionExpiration": {
        "NoncurrentDays": 14,
        "NewerNoncurrentVersions": 3
      },
      "AbortIncompleteMultipartUpload": {
        "DaysAfterInitiation": 7
      }
    }
  ]
}
EOF

aws --endpoint-url <endpoint> s3 mb s3://lifecycle-guide-bkt
aws --endpoint-url <endpoint> s3api put-bucket-lifecycle-configuration --bucket lifecycle-guide-bkt --lifecycle-configuration file://lifecycle.json
aws --endpoint-url <endpoint> s3api get-bucket-lifecycle-configuration --bucket lifecycle-guide-bkt | grep -q "expire-ephemeral-logs"
aws --endpoint-url <endpoint> s3api delete-bucket-lifecycle --bucket lifecycle-guide-bkt
aws --endpoint-url <endpoint> s3 rb s3://lifecycle-guide-bkt
```

### Windows (PowerShell)

```powershell run id=howto-lifecycle-windows needs=server os=windows
$env:AWS_ACCESS_KEY_ID = "s3admin"
$env:AWS_SECRET_ACCESS_KEY = "s3secret"
$env:AWS_DEFAULT_REGION = "us-east-1"
'{"Rules":[{"ID":"expire-ephemeral-logs","Status":"Enabled","Filter":{"And":{"Prefix":"logs/","Tags":[{"Key":"tier","Value":"ephemeral"}]}},"Expiration":{"Days":30}},{"ID":"prune-old-versions-and-uploads","Status":"Enabled","Filter":{"Prefix":""},"NoncurrentVersionExpiration":{"NoncurrentDays":14,"NewerNoncurrentVersions":3},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}}]}' | Set-Content -Encoding ascii lifecycle.json
aws --endpoint-url <endpoint> s3 mb s3://lifecycle-guide-bkt
aws --endpoint-url <endpoint> s3api put-bucket-lifecycle-configuration --bucket lifecycle-guide-bkt --lifecycle-configuration file://lifecycle.json
$lc = (aws --endpoint-url <endpoint> s3api get-bucket-lifecycle-configuration --bucket lifecycle-guide-bkt | Out-String)
if ($lc -notmatch "expire-ephemeral-logs") { throw "lifecycle rule missing from get-bucket-lifecycle-configuration" }
aws --endpoint-url <endpoint> s3api delete-bucket-lifecycle --bucket lifecycle-guide-bkt
aws --endpoint-url <endpoint> s3 rb s3://lifecycle-guide-bkt
```

Monitor lifecycle expirations and aborted uploads via Prometheus counters `awanfs_lifecycle_objects_expired_total`, `awanfs_lifecycle_bytes_expired_total`, and `awanfs_lifecycle_uploads_aborted_total` (see [Prometheus Metrics](../reference/metrics.md)).
