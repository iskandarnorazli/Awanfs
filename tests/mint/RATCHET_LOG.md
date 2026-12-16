# Mint ratchet log

Every test removed from [`passing.txt`](passing.txt) must have a row here with its
reason and the owner decision that allowed it (`tests/mint/ratchet.py --check-removals`).

| test | removed in | reason | decision |
|---|---|---|---|
| `aws-sdk-ruby::presignedPut(bucket_name,file_name)` | #882 | Upstream mint test injects unsigned `x-amz-acl: public-read` on a presigned PUT URL with `X-Amz-SignedHeaders=host`; rejected fail-closed by C1 PickBucket / unsigned `x-amz-*` enforcement | [owner, 2026-12-16](https://github.com/iskandarnorazli/Awanfs/issues/882#issuecomment-7761823350) |
| `aws-sdk-ruby::presignedPost(bucket_name,file_name,expires_in_sec,max_byte_size)` | #882 | Skipped by upstream `aws-sdk-ruby` runner whenever `presignedPut` fails above | [owner, 2026-12-16](https://github.com/iskandarnorazli/Awanfs/issues/882#issuecomment-7761823350) |
| `minio-java::getPresignedObjectUrl()` | #882 | Upstream `minio-java` `FunctionalTest.java:351` injects unsigned `x-amz-acl: bucket-owner-full-control` on presigned PUT URL with `X-Amz-SignedHeaders=host`; rejected fail-closed by C1 | [owner, 2026-12-16](https://github.com/iskandarnorazli/Awanfs/issues/882#issuecomment-7761823350) |
