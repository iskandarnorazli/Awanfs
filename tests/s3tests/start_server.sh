#!/usr/bin/env bash
set -euo pipefail

# Starts awanfs under the conformance profile documented in tests/s3tests/PROFILE.md.
# Used by .github/workflows/s3-tests.yml so the suite's server flags live in one place.

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BIN="${AWANFS_BIN:-$ROOT/server/target/release/awanfs}"
DATA_DIR="${AWANFS_DATA_DIR:-/tmp/awanfs-data}"
USERS_FILE="${AWANFS_USERS_FILE:-/tmp/awanfs-users.toml}"
SSE_KEY_FILE="${AWANFS_SSE_MASTER_KEY_FILE:-/tmp/awanfs-sse-master.key}"
SSE_KMS_KEYS_FILE="${AWANFS_SSE_KMS_KEYS_FILE:-/tmp/awanfs-sse-kms-keys.toml}"
LOG_FILE="${AWANFS_LOG_FILE:-/tmp/awanfs.log}"

mkdir -p "$DATA_DIR"
install -m 600 "$ROOT/tests/s3tests/users.toml" "$USERS_FILE"
printf '000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n' >"$SSE_KEY_FILE"
chmod 600 "$SSE_KEY_FILE"
cat >"$SSE_KMS_KEYS_FILE" <<'EOF'
[keys]
"testkey-1" = "101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f"
"testkey-2" = "303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f"
EOF
chmod 600 "$SSE_KMS_KEYS_FILE"

AWANFS_ACCESS_KEY=AWANFSMAINKEY0000000 \
AWANFS_SECRET_KEY=awanfs-main-secret-for-s3-tests-0000000000 \
AWANFS_LOG=off \
  nohup "$BIN" \
    --port 9000 \
    --data-dir "$DATA_DIR" \
    --auto-compaction off \
    --region default \
    --default-bucket-ownership ObjectWriter \
    --config "$USERS_FILE" \
    --sse-master-key-file "$SSE_KEY_FILE" \
    --sse-kms-keys-file "$SSE_KMS_KEYS_FILE" \
    --lifecycle-day-seconds 2 \
    </dev/null >"$LOG_FILE" 2>&1 &

for _ in $(seq 1 50); do
  if curl -sf http://127.0.0.1:9000/_awanfs/health/ready >/dev/null; then
    exit 0
  fi
  sleep 0.2
done

echo "awanfs did not become ready at http://127.0.0.1:9000/_awanfs/health/ready" >&2
exit 1
