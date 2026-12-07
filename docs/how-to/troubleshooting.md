# Troubleshoot Refused Requests and Startup Failures

Diagnose why `awanfs` refuses to start or rejects an S3 request (`PutObject`, `GetObject`, `CreateBucket`), and trace a failing `<RequestId>` through logs and telemetry.

## 1. Server Refuses to Start (Exit Code `2`)

Run `awanfs check-config` with your exact flags and environment to print every startup problem (`error: <setting>: <reason>`) without opening `--data-dir` or binding any port:

```bash norun: example pre-flight check using operator config path
awanfs check-config --config /etc/awanfs/awanfs.toml --profile production
```

Common startup refusals and fixes:

| Symptom / Cause | Fix |
|---|---|
| No credentials configured | Set `AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`, provide `[[users]]` in `--config`, or pass `--allow-anonymous` for local testing. |
| `--allow-anonymous` combined with `--config` users | Remove `--allow-anonymous` when defining `[[users]]` in `--config` (`#130`). |
| `--profile production` check fails | Fix every reported line: disable `--allow-anonymous`, configure `--cert`/`--key`, remove `--http-port`, use non-default secrets `>= 32` bytes, do not bind `0.0.0.0` without TLS, and use `--durability group` or `strict` (not `fast`). |
| Permission error on Unix (`chmod 600`) | Run `chmod 600` on `--config`, `--sse-master-key-file`, and `--sse-kms-keys-file`. The server refuses to start when group or others can read or write secret files. |
| Unsupported IAM policy fields | Remove `Condition`, `Principal`, and `NotAction` from `[[users]]` policies in `awanfs.toml` (AwanFS refuses them at startup rather than silently ignoring them). |
| `.awanfs.lock` held or port in use | Confirm no other `awanfs` process is running against the same `--data-dir` or `--port`. While stopped, inspect volumes read-only with `awanfs inspect-volume <DATA_DIR>`. |
| `--sandbox` refused on Linux | Ensure `--data-dir` is set, `--otlp-endpoint` is not set, and the host kernel supports Landlock. |

## 2. `PUT` or S3 Request Fails with `403`

- **`403 AccessDenied`:**
  - **IAM policy:** An explicit `Deny` statement in `awanfs.toml` or the bucket policy overrides `Allow`, or no statement grants the action (for example `s3:PutObject`) on `arn:aws:s3:::<bucket>/*`. Check `authz_reason` in the stderr JSON log.
  - **mTLS mismatch (`#360`):** When `--client-ca` is enabled, a verified client certificate whose URI SAN matches no `client_cert_uri` in `--config`, or a request carrying a SigV4 signature for a different user than the certificate's `client_cert_uri`, is rejected with `403 AccessDenied`.
  - **Public Access Block / ACL:** Bucket Public Access Block or Object Ownership (`BucketOwnerEnforced`) may block ACL-based writes.
- **`403 SignatureDoesNotMatch`:**
  - Verify `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` match `AWANFS_ACCESS_KEY` / `AWANFS_SECRET_KEY` or the user entry in `--config`.
  - Confirm the SDK or CLI uses path-style or matching virtual-host `Host` header, and check whether `x-amz-content-sha256` matches the payload body.
- **`403 RequestTimeTooSkewed`:**
  - Synchronize clock drift between client and server (for example with `chrony` or `systemd-timesyncd`).

## 3. `PUT` Fails with `400`

- **`400 InvalidRequest` ("Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection."):**
  - Enable TLS (`--cert` and `--key`), or pass `--allow-ssec-over-http` (`AWANFS_ALLOW_SSEC_OVER_HTTP=1`) if AwanFS sits behind a TLS-terminating reverse proxy.
- **`400 InvalidBucketName` / `400 InvalidObjectName` / `400 KeyTooLongError`:**
  - Bucket names must be `3` to `63` lowercase alphanumeric/hyphen characters; object keys must be non-empty and at most `1024` UTF-8 bytes.
- **`400 InvalidArgument` (region or Object Lock):**
  - Ensure `AWS_DEFAULT_REGION` / `CreateBucket` `LocationConstraint` matches `--region` (default `us-east-1`).
  - Passing `x-amz-object-lock-*` headers requires Object Lock to be enabled on the bucket (`InvalidRequest`: `Bucket is missing Object Lock Configuration`).
- **`400 InvalidDigest`:**
  - Client `Content-MD5` or `x-amz-checksum-*` did not match the transmitted bytes.

## 4. `503 SlowDown` or `503 not ready`

- **`503 SlowDown` (with `Retry-After` header):**
  - The server's in-flight request body half of `--memory-budget` is saturated (`100 ms` admission wait expired).
  - Check `awanfs_memory_bodies_rejected_total` and `awanfs_memory_bodies_in_use_bytes` in `/_awanfs/metrics`.
  - Fix: raise `--memory-budget`, use multipart uploads (`> 4 MiB` objects stream directly instead of buffering), or throttle client concurrency (`--max-connections`).
- **`503` on `/_awanfs/health/ready` (`not ready: <reason>`):**
  - Run `awanfs status --url http://127.0.0.1:9000` (or your `--admin-listen` URL; exits `0` ready, `1` not ready, `2` unreachable).
  - Readiness returns `503` while replaying volumes at startup, while draining during shutdown, or when no writable volume is open.

## 5. `408 RequestTimeout` and `501 NotImplemented`

- **`408 RequestTimeout`:**
  - The client paused longer than `--body-idle-timeout` (default `20s`) between body frames, or exceeded the `20 s` header idle timeout. Increase `--body-idle-timeout` (e.g. `60s`) for slow networks or check stalled client connections.
- **`501 NotImplemented`:**
  - `x-amz-server-side-encryption: AES256` (or bucket default `AES256`) was requested without `--sse-master-key-file`, or `aws:kms` was requested without `--sse-kms-keys-file`. See [Encryption Setup and Key Rotation](encryption.md).
  - Unimplemented S3 sub-resources (such as `?website`) also return `501 NotImplemented`; see [S3 Compatibility](../s3-compatibility.md).

## 6. Trace a Failing `<RequestId>` Across Logs and Traces

Every S3 response includes the `x-amz-request-id` header, and every S3 XML error body embeds `<RequestId>...</RequestId>` (24 uppercase hex characters).

1. **Stderr JSON request log (enabled by default unless `AWANFS_LOG=off`):**

   Filter stderr or `journalctl -u awanfs` for that ID to inspect `operation`, `status`, `duration_us`, `bytes_in`, and `authz_reason`:

   ```bash norun: filters systemd journal logs for a specific S3 RequestId
   sudo journalctl -u awanfs -o cat | grep '"request_id":"000000000000000100000001"'
   ```

2. **S3 Access Log (`--access-log <file>`):**

   Search the access log file for the same 24-character request ID to correlate requester access key, client IP, request URI, S3 error code, and total latency in milliseconds.

3. **OpenTelemetry Traces (`--otlp-endpoint`):**

   When `--otlp-endpoint` is active, send a W3C `traceparent` header from your client and search Tempo or Jaeger by trace ID (or `request_id` span attribute) to see request timing alongside child spans for volume writes and disk syncs.

See [S3 Error Codes](../reference/error-codes.md), [Prometheus Metrics](../reference/metrics.md), and [Admin HTTP API](../reference/admin-api.md) for the complete reference tables.
