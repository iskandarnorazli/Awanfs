# Clients, SDKs, and Migration

You can switch supported S3 tools (`aws` CLI, `boto3`, and S3 clients speaking the implemented subset in [`API_SPECIFICATION.md`](../API_SPECIFICATION.md)) by pointing `endpoint_url` at `http://127.0.0.1:9000` (path-style by default) and supplying matching SigV4 credentials. Features outside that subset return `501 NotImplemented` or are tracked in [`FEATURES.md`](../FEATURES.md) and [`features.toml`](../features.toml). [`s3-compatibility.md`](s3-compatibility.md) lists each operation's status.

Start `awanfs` with matching credentials (`AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret`) before running any of the examples below. Among client SDKs, **`boto3`** (via [`server/tests/test_boto3_compat.py`](../server/tests/test_boto3_compat.py), `ceph/s3-tests`, and `Docs examples`), **`aws` CLI**, **`@aws-sdk/client-s3` (`3.750.0`)**, **`aws-sdk-go-v2` (`v1.78.2`)**, and **`aws-sdk-s3` (`1.163.0`)** run in CI; examples for Polars, DuckDB, `s5cmd`, and `rclone` on this page are configuration snippets not executed in `Docs examples` (with `rclone` and `s5cmd` verified separately in `client-compat.yml` and `ecosystem-compat.yml`).

## Connection Reuse on Windows

Windows clients should reuse connections (HTTP keep-alive, which the AWS SDKs and the `aws` CLI do by default). Opening a new loopback connection costs about 15 ms on Windows, against 0.05 ms on Linux. The cost is in the Rust and Windows socket layer: a bare `std` or `tokio` listener costs the same ([`measurements/2026-11-20-windows-connect.md`](../measurements/2026-11-20-windows-connect.md), #248). A request on an open connection costs well under 1 ms.

## Python (`boto3`, Polars, DuckDB)

### Standard `boto3` Client (Tested in CI)

```python run id=clients-boto3 needs=server os=any
import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:9000",
    aws_access_key_id="s3admin",
    aws_secret_access_key="s3secret",
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
)

s3.create_bucket(Bucket="ai-checkpoints")
s3.put_object(Bucket="ai-checkpoints", Key="models/resnet50.pt", Body=b"...model weights v1...")
s3.put_object(Bucket="ai-checkpoints", Key="models/resnet50.pt", Body=b"...model weights v2...")

resp = s3.get_object(Bucket="ai-checkpoints", Key="models/resnet50.pt", Range="bytes=0-1023")
header_chunk = resp["Body"].read()

s3.delete_object(Bucket="ai-checkpoints", Key="models/resnet50.pt")
s3.delete_objects(
    Bucket="ai-checkpoints",
    Delete={"Objects": [{"Key": "k1"}, {"Key": "k2"}], "Quiet": False},
)

# Distributed atomic lock using If-None-Match: *
s3.put_object(
    Bucket="ai-checkpoints",
    Key="locks/training-job-42.lock",
    Body=b"worker-node-01",
    IfNoneMatch="*",
)
```

### Polars and DuckDB (Standard S3 Path-Style Configuration; Not Run in CI)

```python norun: requires polars and pre-seeded parquet object
import polars as pl

storage_options = {
    "aws_endpoint_url": "http://127.0.0.1:9000",
    "aws_access_key_id": "s3admin",
    "aws_secret_access_key": "s3secret",
    "aws_region": "us-east-1",
    "aws_allow_http": "true",
}
df = pl.read_parquet("s3://ai-checkpoints/datasets/events.parquet", storage_options=storage_options)
```

```sql norun: requires DuckDB CLI and remote httpfs extension
INSTALL httpfs;
LOAD httpfs;

SET s3_endpoint='127.0.0.1:9000';
SET s3_use_ssl=false;
SET s3_url_style='path';
SET s3_access_key_id='s3admin';
SET s3_secret_access_key='s3secret';

SELECT count(*) FROM read_parquet('s3://ai-checkpoints/datasets/*.parquet');
```

## JavaScript / TypeScript (`@aws-sdk/client-s3` `3.750.0`; Tested in CI)

```typescript run id=clients-js needs=server os=linux
import { S3Client, CreateBucketCommand, PutObjectCommand, GetObjectCommand, DeleteObjectCommand } from "@aws-sdk/client-s3";

const s3 = new S3Client({
  endpoint: "http://127.0.0.1:9000",
  region: "us-east-1",
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID ?? "s3admin",
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY ?? "s3secret",
  },
  forcePathStyle: true,
});

await s3.send(new CreateBucketCommand({ Bucket: "app-assets" }));
await s3.send(new PutObjectCommand({ Bucket: "app-assets", Key: "logo.png", Body: Buffer.from("...") }));
const getResp = await s3.send(new GetObjectCommand({ Bucket: "app-assets", Key: "logo.png", Range: "bytes=0-511" }));
await getResp.Body.transformToByteArray();
await s3.send(new DeleteObjectCommand({ Bucket: "app-assets", Key: "logo.png" }));
```

## Go (`aws-sdk-go-v2` `v1.78.2`; Tested in CI)

```go run id=clients-go needs=server os=linux
package main

import (
	"context"
	"log"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func main() {
	cfg, err := config.LoadDefaultConfig(context.TODO(),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("s3admin", "s3secret", "")),
		config.WithRegion("us-east-1"),
	)
	if err != nil {
		log.Fatal(err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://127.0.0.1:9000")
		o.UsePathStyle = true
	})
	if _, err := client.CreateBucket(context.TODO(), &s3.CreateBucketInput{Bucket: aws.String("data")}); err != nil {
		log.Fatal(err)
	}
	if _, err := client.PutObject(context.TODO(), &s3.PutObjectInput{
		Bucket: aws.String("data"),
		Key:    aws.String("log.txt"),
		Body:   strings.NewReader("hello world"),
	}); err != nil {
		log.Fatal(err)
	}
}
```

## Rust (`aws-sdk-s3` `1.163.0`; Tested in CI)

```rust run id=clients-rust needs=server os=linux
use aws_sdk_s3::config::{BehaviorVersion, Builder, Credentials, Region};
use aws_sdk_s3::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url("http://127.0.0.1:9000")
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("s3admin", "s3secret", None, None, "static"))
        .force_path_style(true)
        .build();
    let client = Client::from_conf(config);
    client.create_bucket().bucket("rust-bucket").send().await?;
    client.put_object().bucket("rust-bucket").key("records.json").body(b"{}".to_vec().into()).send().await?;
    Ok(())
}
```

## CLI Tools (`aws s3`, `s5cmd`)

### AWS CLI (`aws s3` / `aws s3api`, Tested in CI)

```bash run id=clients-aws-cli needs=server os=linux
export AWS_ACCESS_KEY_ID=s3admin
export AWS_SECRET_ACCESS_KEY=s3secret
export AWS_DEFAULT_REGION=us-east-1

aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://my-bucket
aws --endpoint-url http://127.0.0.1:9000 s3 cp ./dataset.tar.gz s3://my-bucket/
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://my-bucket/
aws --endpoint-url http://127.0.0.1:9000 s3 rm s3://my-bucket/dataset.tar.gz
```

### `s5cmd` (Standard S3 Endpoint Override; Not Run in CI)

```bash norun: requires s5cmd and ./local-folder/
export AWS_ACCESS_KEY_ID="s3admin"
export AWS_SECRET_ACCESS_KEY="s3secret"

s5cmd --endpoint-url http://127.0.0.1:9000 cp ./local-folder/ s3://my-bucket/
```

## Conditional Writes and ETag Semantics

AwanFS evaluates `If-Match`, `If-None-Match`, `If-Unmodified-Since`, and `If-Modified-Since` at commit time under the per-key lock on `PutObject`, `CompleteMultipartUpload`, and `CopyObject` (destination preconditions, alongside `x-amz-copy-source-if-*` for copy sources), plus conditional `DeleteObject` / `DeleteObjects` headers ([`server/src/precondition.rs`](../server/src/precondition.rs)).

- **Plaintext content-MD5 ETags vs ABA rewrites:** For unencrypted single-part objects under the default `--etag-mode md5`, AwanFS follows standard S3 semantics and sets the ETag to the quoted hex MD5 of the plaintext payload. Because the ETag is derived from content rather than a per-write nonce, overwriting a key with byte-identical plaintext produces the same ETag. If a concurrent writer performs an `A -> B -> A` rewrite between a client's read and its `If-Match: "<etag>"` write, the ETag still matches. Deployments that need protection against identical-content ABA rewrites can enable `--etag-mode write-unique` (`#898`), enable bucket versioning (and check `x-amz-version-id`), or use SSE-C.
- **SSE-C and SSE-KMS opaque ETags:** Objects encrypted with SSE-C (`x-amz-server-side-encryption-customer-*`) or SSE-KMS (`aws:kms`) use an opaque ETag computed from the ciphertext and per-object nonce rather than the plaintext MD5, so each SSE-C / SSE-KMS write produces a distinct ETag even for identical plaintext (whereas `SSE-S3` keeps the single-part plaintext MD5 ETag matching AWS S3).
- **Weak ETag (`W/`) exclusion:** Precondition evaluation enforces RFC 7232 / S3 comparison rules. Strong comparison on `If-Match` excludes weak ETags (`W/"..."` and `w/"..."`), returning `412 PreconditionFailed`, while `If-None-Match` uses weak comparison and rejects a write with `412 PreconditionFailed` when the underlying ETag matches the live object.

## Migrating from MinIO / Ceph / AWS S3

### Wire Compatibility and Converter-Free Migration

- AwanFS's columnar `ObjectMeta` index, `meta/` segments, and format-4 WORM needle volumes are internal storage formats; data enters and leaves over HTTP/HTTPS S3 XML/REST.
- Unimplemented S3 sub-resources (such as `?notification`, `?replication`, or `?select`) return `501 NotImplemented` (`ARCHITECTURE.md` Decision 61), and error responses follow `<Code><Message><Resource><RequestId>` ([`server/src/xml.rs`](../server/src/xml.rs#L48-L65)).

### Updates, Deletes, and Auto-Compaction

1. **Overwrites (`PutObject`):** Appends a fresh needle to the active volume under a striped key lock (acquired only at commit for `> 4 MiB` streamed PUTs) and swaps the index row atomically.
2. **Single-Object Deletes (`DeleteObject`):** Appends a tombstone needle (or delete marker when versioned) and updates the index (`204 No Content`, idempotent if missing when unversioned).
3. **Multi-Object Batch Deletes (`DeleteObjects`):** `POST /{bucket}?delete` deletes `1..=1000` keys per `<Delete>` XML request and returns `<DeleteResult>` XML (`Content-MD5` is not checked on `DeleteObjects`).
4. **Background Compaction:** Runs every `600s` (unless `--auto-compaction off`) when dead space in the oldest volume is `>= 20%` (and a lone active volume is `>= 1 GiB`), rate-limited to `50 MB/s` default (`--compaction-rate`).

### Hardware Checksums and Software Fallback

- `StreamingDigest` ([`server/src/digest.rs`](../server/src/digest.rs)) uses `is_x86_feature_detected!("sse4.2") || is_x86_feature_detected!("avx2")` or `aarch64` CRC detection with a bit-identical pure-Rust software fallback (`StreamingDigest::new_software_fallback()`, 256-entry `0x82F63B78` CRC32C table), verified across 9 buffer sizes in [`server/tests/streaming_digest_test.rs`](../server/tests/streaming_digest_test.rs).

### Live Migration Example with `rclone` (Not Run in CI)

1. Configure `rclone.conf` (using server credentials matching `AWANFS_ACCESS_KEY`/`AWANFS_SECRET_KEY`):
   ```ini norun: rclone configuration snippet
   [new-awanfs]
   type = s3
   provider = Other
   access_key_id = s3admin
   secret_access_key = s3secret
   endpoint = http://127.0.0.1:9000
   force_path_style = true
   ```
2. Run bulk transfer and final delta sync:
   ```bash norun: requires second MinIO server and rclone
   rclone sync legacy-minio:my-production-bucket new-awanfs:my-production-bucket --transfers 32 --checkers 64 -P
   rclone sync legacy-minio:my-production-bucket new-awanfs:my-production-bucket --checksum
   ```
