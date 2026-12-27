# Reference Out-of-Process KMS Helper (`helper-rpc`, #899)

`kms_helper_local.py` is a minimal reference implementation of the AwanFS
External KMS Helper RPC v1 protocol (`--sse-kms-provider helper-rpc`).

## Wire Protocol v1

- Transport: `unix://<abs-path>` (`0600` owner-only socket), `pipe://\\.\pipe\<name>` (Windows), or `mtls://<host>:<port>` (TLS 1.3 mTLS).
- Framing: `[len: u32 big-endian][UTF-8 JSON]`, `1 <= len <= 65536`.
- Every request carries `protocol_version: 1`, `request_id: u64`, and `op` in `{"Health", "KeyExists", "WrapDek", "UnwrapDek"}`.
- Every response echoes `protocol_version: 1` and `request_id`, carries `op` in `{"HealthOk", "KeyExistsOk", "WrapDekOk", "UnwrapDekOk", "Error"}`, and must contain no unknown fields.
- `WrapDek` MUST cryptographically bind `aad_b64` (the 32-byte `TAG_SSE v3` object/version/context binding digest), and `UnwrapDek` MUST reject mismatches with `code: "AuthTagMismatch"`.

## Running with AwanFS

```bash
# 1. Start the reference helper on a mode-0600 Unix socket:
python3 deploy/kms-helper-local/kms_helper_local.py \
  --socket /tmp/awanfs-kms.sock \
  --keys-json /path/to/keys.json

# 2. Build and start AwanFS with --features kms-external:
cargo run --manifest-path server/Cargo.toml --features kms-external -- \
  --data-dir /tmp/awanfs-data \
  --allow-anonymous \
  --sse-kms-provider helper-rpc \
  --sse-kms-endpoint unix:///tmp/awanfs-kms.sock
```
