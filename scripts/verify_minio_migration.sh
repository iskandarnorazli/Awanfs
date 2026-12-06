#!/usr/bin/env bash
# Verifies MinIO -> AwanFS bucket migration using the verbatim commands in docs/migrate-from-minio.md (#665).
# Modes:
#   bash scripts/verify_minio_migration.sh                         Run full end-to-end MinIO -> AwanFS verification
#   bash scripts/verify_minio_migration.sh --extract [DOC]         Print JSON array of commands in migrate-block
#   bash scripts/verify_minio_migration.sh --check-executed DOC LOG Assert every migrate-block command is in LOG
#   bash scripts/verify_minio_migration.sh --run-block [DOC]       Run extracted migrate-block commands and check coverage
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEFAULT_DOC="$ROOT/docs/migrate-from-minio.md"
MINIO_RELEASE="${MINIO_RELEASE:-RELEASE.2025-09-07T16-13-09Z}"
RCLONE_RELEASE="${RCLONE_RELEASE:-v1.69.1}"

extract_commands() {
  local doc="$1"
  python3 - "$doc" <<'PY'
import json
import sys

doc_path = sys.argv[1]
START = "<!-- awanfs:migrate-block:start -->"
END = "<!-- awanfs:migrate-block:end -->"

with open(doc_path, encoding="utf-8") as fh:
    lines = fh.read().splitlines()

start_idx = None
end_idx = None
for i, line in enumerate(lines):
    s = line.strip()
    if s == START:
        if start_idx is not None:
            print(f"duplicate {START} marker in {doc_path}", file=sys.stderr)
            sys.exit(1)
        start_idx = i
    elif s == END:
        if start_idx is None:
            print(f"{END} marker appears before {START} in {doc_path}", file=sys.stderr)
            sys.exit(1)
        end_idx = i
        break

if start_idx is None or end_idx is None:
    print(f"missing migrate-block markers ({START} .. {END}) in {doc_path}", file=sys.stderr)
    sys.exit(1)

inner = lines[start_idx + 1 : end_idx]
has_fence = any(l.strip().startswith("```") for l in inner)

code_lines = []
in_fence = False
for line in inner:
    stripped = line.strip()
    if has_fence:
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            code_lines.append(line)
    else:
        code_lines.append(line)

if in_fence:
    print(f"unclosed code fence inside migrate-block in {doc_path}", file=sys.stderr)
    sys.exit(1)

commands = []
buf = []
for raw in code_lines:
    s = raw.strip()
    if not buf and (not s or s.startswith("#")):
        continue
    if s.endswith("\\"):
        part = s[:-1].rstrip()
        if part:
            buf.append(part)
        continue
    buf.append(s)
    cmd = " ".join(p for p in buf if p)
    if cmd:
        commands.append(cmd)
    buf = []

if buf:
    cmd = " ".join(p for p in buf if p)
    if cmd:
        commands.append(cmd)

if not commands:
    print(f"no commands found inside migrate-block in {doc_path}", file=sys.stderr)
    sys.exit(1)

print(json.dumps(commands))
PY
}

check_executed() {
  local doc="$1"
  local executed_json="$2"
  python3 - "$doc" "$executed_json" "$(extract_commands "$doc")" <<'PY'
import json
import sys

doc_path, exec_path, expected_raw = sys.argv[1:4]
expected = json.loads(expected_raw)
with open(exec_path, encoding="utf-8") as fh:
    executed = json.load(fh)

if not isinstance(executed, list):
    print(f"executed log {exec_path} is not a JSON list", file=sys.stderr)
    sys.exit(1)

missing = [cmd for i, cmd in enumerate(expected) if i >= len(executed) or executed[i] != cmd]
if missing or len(executed) != len(expected):
    print(
        f"FAIL: not every migrate-block command from {doc_path} was executed "
        f"(executed {len(executed)}/{len(expected)})",
        file=sys.stderr,
    )
    for m in missing:
        print(f"  unexecuted or mismatched command: {m}", file=sys.stderr)
    sys.exit(1)

print(f"ok    migrate-block coverage: {len(executed)}/{len(expected)} commands executed verbatim")
PY
}

run_extracted_block() {
  local doc="$1"
  local work_tmp="${2:-}"
  local own_tmp=0
  if [ -z "$work_tmp" ]; then
    work_tmp="$(mktemp -d)"
    own_tmp=1
  else
    mkdir -p "$work_tmp"
  fi
  local extracted_json="$work_tmp/extracted.json"
  local executed_json="$work_tmp/executed.json"
  extract_commands "$doc" > "$extracted_json"
  printf '[]\n' > "$executed_json"

  local count
  count=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))))' "$extracted_json")
  local i=0
  local rc=0
  while [ "$i" -lt "$count" ]; do
    local cmd
    cmd=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[int(sys.argv[2])])' "$extracted_json" "$i")
    echo "[migrate-block $((i + 1))/$count] $cmd"
    if bash -euo pipefail -c "$cmd"; then
      python3 - "$executed_json" "$cmd" <<'PY'
import json, sys
p, c = sys.argv[1], sys.argv[2]
arr = json.load(open(p, encoding="utf-8"))
arr.append(c)
with open(p, "w", encoding="utf-8") as fh:
    json.dump(arr, fh)
PY
    else
      rc=$?
      echo "FAIL  migrate-block command $((i + 1)) exited $rc: $cmd" >&2
      break
    fi
    i=$((i + 1))
  done

  if ! check_executed "$doc" "$executed_json"; then
    rc=1
  fi
  if [ "$own_tmp" -eq 1 ]; then
    rm -rf "$work_tmp"
  fi
  return "$rc"
}

case "${1:-}" in
  --extract)
    extract_commands "${2:-$DEFAULT_DOC}"
    exit 0
    ;;
  --check-executed)
    [ $# -ge 3 ] || { echo "usage: $0 --check-executed DOC EXECUTED_JSON" >&2; exit 2; }
    check_executed "$2" "$3"
    exit 0
    ;;
  --run-block)
    run_extracted_block "${2:-$DEFAULT_DOC}"
    exit $?
    ;;
  "")
    ;;
  *)
    echo "unknown option: $1" >&2
    exit 2
    ;;
esac

resolve_awanfs() {
  local cand="${AWANFS_BIN:-$ROOT/server/target/release/awanfs}"
  if [ -x "$cand" ]; then
    echo "$cand"
    return 0
  fi
  if [ -x "$cand.exe" ]; then
    echo "$cand.exe"
    return 0
  fi
  if command -v awanfs >/dev/null 2>&1; then
    command -v awanfs
    return 0
  fi
  echo "no awanfs binary at $cand: run cargo build --locked --release --bin awanfs --manifest-path server/Cargo.toml" >&2
  return 2
}

fetch_minio() {
  local dest_dir="$ROOT/.tmp/minio"
  local dest="$dest_dir/minio"
  if [ -n "${MINIO_BIN:-}" ] && [ -x "${MINIO_BIN}" ]; then
    echo "$MINIO_BIN"
    return 0
  fi
  if [ -x "$dest" ]; then
    echo "$dest"
    return 0
  fi
  if command -v minio >/dev/null 2>&1; then
    command -v minio
    return 0
  fi
  mkdir -p "$dest_dir"
  local fetched=0
  if command -v docker >/dev/null 2>&1; then
    if docker pull "quay.io/minio/minio:${MINIO_RELEASE}" >/dev/null 2>&1; then
      local cid
      cid=$(docker create "quay.io/minio/minio:${MINIO_RELEASE}")
      if docker cp "$cid:/usr/bin/minio" "$dest" >/dev/null 2>&1; then
        fetched=1
      fi
      docker rm "$cid" >/dev/null 2>&1 || true
    fi
  fi
  if [ "$fetched" -eq 0 ] && command -v go >/dev/null 2>&1; then
    local src_tmp
    src_tmp="$(mktemp -d)"
    git clone -q --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio "$src_tmp"
    (cd "$src_tmp" && CGO_ENABLED=0 go build -trimpath -o "$dest" .)
    rm -rf "$src_tmp"
    fetched=1
  fi
  if [ "$fetched" -eq 1 ] && [ -f "$dest" ]; then
    chmod +x "$dest"
    echo "$dest"
    return 0
  fi
  echo "unable to locate or fetch MinIO ${MINIO_RELEASE}" >&2
  return 2
}

fetch_rclone() {
  local dest_dir="$ROOT/.tmp/rclone"
  local dest="$dest_dir/rclone"
  if [ -n "${RCLONE_BIN:-}" ] && [ -x "${RCLONE_BIN}" ]; then
    echo "$RCLONE_BIN"
    return 0
  fi
  if [ -x "$dest" ]; then
    echo "$dest"
    return 0
  fi
  if command -v rclone >/dev/null 2>&1; then
    command -v rclone
    return 0
  fi
  mkdir -p "$dest_dir"
  local arch="amd64"
  case "$(uname -m)" in
    aarch64|arm64) arch="arm64" ;;
  esac
  local zip_tmp
  zip_tmp="$(mktemp -d)"
  curl -fsSL --retry 5 "https://github.com/rclone/rclone/releases/download/${RCLONE_RELEASE}/rclone-${RCLONE_RELEASE}-linux-${arch}.zip" -o "$zip_tmp/rclone.zip"
  python3 - "$zip_tmp/rclone.zip" "$zip_tmp/out" <<'PY'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1]) as zf:
    zf.extractall(sys.argv[2])
PY
  local bin_found
  bin_found=$(find "$zip_tmp/out" -type f -name rclone | head -n 1)
  cp "$bin_found" "$dest"
  chmod +x "$dest"
  rm -rf "$zip_tmp"
  echo "$dest"
}

command -v aws >/dev/null 2>&1 || { echo "aws CLI is not installed" >&2; exit 2; }
command -v curl >/dev/null 2>&1 || { echo "curl is not installed" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "python3 is not installed" >&2; exit 2; }

AWANFS_BIN="$(resolve_awanfs)"
MINIO_BIN="$(fetch_minio)"
RCLONE_BIN="$(fetch_rclone)"
export PATH="$(dirname "$RCLONE_BIN"):$PATH"

echo "awanfs: $("$AWANFS_BIN" --version 2>&1 || true)"
echo "minio:  $("$MINIO_BIN" --version 2>&1 | head -n 2)"
echo "rclone: $(rclone --version 2>&1 | head -n 1)"

WORK_DIR="$(mktemp -d)"
MINIO_DATA="$WORK_DIR/minio-data"
AWANFS_DATA="$WORK_DIR/awanfs-data"
LOG_DIR="$WORK_DIR/logs"
mkdir -p "$MINIO_DATA" "$AWANFS_DATA" "$LOG_DIR"

MINIO_PID=""
AWANFS_PID=""
FAILED=1

cleanup() {
  local rc=$?
  [ -n "$MINIO_PID" ] && kill "$MINIO_PID" 2>/dev/null || true
  [ -n "$AWANFS_PID" ] && kill "$AWANFS_PID" 2>/dev/null || true
  [ -n "$MINIO_PID" ] && wait "$MINIO_PID" 2>/dev/null || true
  [ -n "$AWANFS_PID" ] && wait "$AWANFS_PID" 2>/dev/null || true
  if [ "$rc" -ne 0 ] || [ "$FAILED" -ne 0 ]; then
    echo "--- MinIO log tail ---" >&2
    tail -n 30 "$LOG_DIR/minio.log" 2>/dev/null >&2 || true
    echo "--- AwanFS log tail ---" >&2
    tail -n 30 "$LOG_DIR/awanfs.log" 2>/dev/null >&2 || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

MINIO_PORT="$(free_port)"
MINIO_CONSOLE_PORT="$(free_port)"
AWANFS_PORT="$(free_port)"

export AWS_ACCESS_KEY_ID="migadmin"
export AWS_SECRET_ACCESS_KEY="migadminsecret"
export AWS_DEFAULT_REGION="us-east-1"
export AWS_PAGER=""
export MINIO_ENDPOINT="http://127.0.0.1:${MINIO_PORT}"
export AWANFS_ENDPOINT="http://127.0.0.1:${AWANFS_PORT}"
export SRC_BUCKET="mig-src"
export DST_BUCKET="mig-src"
export WORK_DIR

MINIO_KMS_KEY_B64=$(python3 -c 'import base64; print(base64.b64encode(bytes(range(32))).decode())')
MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" \
MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" \
MINIO_UPDATE="off" \
MINIO_BROWSER="off" \
MINIO_KMS_SECRET_KEY="mig-minio-key:${MINIO_KMS_KEY_B64}" \
  "$MINIO_BIN" server "$MINIO_DATA" \
  --address "127.0.0.1:${MINIO_PORT}" \
  --console-address "127.0.0.1:${MINIO_CONSOLE_PORT}" \
  >"$LOG_DIR/minio.log" 2>&1 &
MINIO_PID=$!

minio_ready=0
for _ in $(seq 1 120); do
  if curl -sf "${MINIO_ENDPOINT}/minio/health/live" >/dev/null 2>&1; then
    minio_ready=1
    break
  fi
  sleep 0.1
done
[ "$minio_ready" -eq 1 ] || { echo "MinIO failed to start" >&2; exit 1; }

python3 -c 'print("".join(f"{i:02x}" for i in range(32)))' > "$WORK_DIR/master.key"
chmod 600 "$WORK_DIR/master.key"

AWANFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" \
AWANFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
  "$AWANFS_BIN" --port "$AWANFS_PORT" --data-dir "$AWANFS_DATA" --sse-master-key-file "$WORK_DIR/master.key" \
  >"$LOG_DIR/awanfs.log" 2>&1 &
AWANFS_PID=$!

awanfs_ready=0
for _ in $(seq 1 120); do
  if curl -sf "${AWANFS_ENDPOINT}/_awanfs/health/ready" >/dev/null 2>&1; then
    awanfs_ready=1
    break
  fi
  sleep 0.1
done
[ "$awanfs_ready" -eq 1 ] || { echo "AwanFS failed to start" >&2; exit 1; }

cat > "$WORK_DIR/rclone.conf" <<EOF
[minio]
type = s3
provider = Minio
access_key_id = ${AWS_ACCESS_KEY_ID}
secret_access_key = ${AWS_SECRET_ACCESS_KEY}
endpoint = ${MINIO_ENDPOINT}
region = us-east-1
force_path_style = true

[awanfs]
type = s3
provider = Other
access_key_id = ${AWS_ACCESS_KEY_ID}
secret_access_key = ${AWS_SECRET_ACCESS_KEY}
endpoint = ${AWANFS_ENDPOINT}
region = us-east-1
force_path_style = true
EOF
export RCLONE_CONFIG="$WORK_DIR/rclone.conf"

echo "=== Populating MinIO fixture bucket: ${SRC_BUCKET} ==="
aws --endpoint-url "$MINIO_ENDPOINT" s3api create-bucket --bucket "$SRC_BUCKET" >/dev/null
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-bucket-versioning --bucket "$SRC_BUCKET" --versioning-configuration Status=Enabled

# 1. Plain object
printf 'hello plain object from minio\n' > "$WORK_DIR/plain.txt"
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key plain.txt --body "$WORK_DIR/plain.txt" >/dev/null

# 2. 20 MiB multipart object (two 10 MiB parts)
python3 - "$WORK_DIR/part1.bin" "$WORK_DIR/part2.bin" "$WORK_DIR/multipart-20m.bin" <<'PY'
import os, sys
p1 = (b"AWANFS-MP-PART1-" * ((10 * 1024 * 1024) // 16))
p2 = (b"AWANFS-MP-PART2-" * ((10 * 1024 * 1024) // 16))
assert len(p1) == 10 * 1024 * 1024 and len(p2) == 10 * 1024 * 1024
open(sys.argv[1], "wb").write(p1)
open(sys.argv[2], "wb").write(p2)
open(sys.argv[3], "wb").write(p1 + p2)
PY
mp_uid=$(aws --endpoint-url "$MINIO_ENDPOINT" s3api create-multipart-upload --bucket "$SRC_BUCKET" --key big/multipart-20m.bin --query UploadId --output text)
mp_e1=$(aws --endpoint-url "$MINIO_ENDPOINT" s3api upload-part --bucket "$SRC_BUCKET" --key big/multipart-20m.bin --part-number 1 --upload-id "$mp_uid" --body "$WORK_DIR/part1.bin" --query ETag --output text)
mp_e2=$(aws --endpoint-url "$MINIO_ENDPOINT" s3api upload-part --bucket "$SRC_BUCKET" --key big/multipart-20m.bin --part-number 2 --upload-id "$mp_uid" --body "$WORK_DIR/part2.bin" --query ETag --output text)
aws --endpoint-url "$MINIO_ENDPOINT" s3api complete-multipart-upload --bucket "$SRC_BUCKET" --key big/multipart-20m.bin --upload-id "$mp_uid" --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$mp_e1},{\"PartNumber\":2,\"ETag\":$mp_e2}]}" >/dev/null

# 3. Versioned key (overwrite -> 2 versions) + delete marker (1 version + 1 delete marker)
printf 'version-1-superseded\n' > "$WORK_DIR/ver1.txt"
printf 'version-2-current\n' > "$WORK_DIR/ver2.txt"
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key ver/history.txt --body "$WORK_DIR/ver1.txt" >/dev/null
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key ver/history.txt --body "$WORK_DIR/ver2.txt" >/dev/null
printf 'to-be-deleted\n' > "$WORK_DIR/del.txt"
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key ver/deleted.txt --body "$WORK_DIR/del.txt" >/dev/null
aws --endpoint-url "$MINIO_ENDPOINT" s3api delete-object --bucket "$SRC_BUCKET" --key ver/deleted.txt >/dev/null

# 4. Tagged object
printf 'tagged object payload\n' > "$WORK_DIR/tagged.txt"
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key tagged/item.txt --body "$WORK_DIR/tagged.txt" --tagging "env=prod&team=storage" >/dev/null

# 5. User metadata + Content-Type + Cache-Control
printf '{"service":"awanfs","migrated":true}\n' > "$WORK_DIR/headers.json"
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key meta/headers.json --body "$WORK_DIR/headers.json" \
  --content-type "application/json" --cache-control "max-age=3600, public" --metadata "author=iskandar,project=awanfs" >/dev/null

# 6. SSE-S3 encrypted object
printf 'confidential sse-s3 payload\n' > "$WORK_DIR/encrypted.txt"
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-object --bucket "$SRC_BUCKET" --key secret/encrypted.txt --body "$WORK_DIR/encrypted.txt" --server-side-encryption AES256 >/dev/null
src_sse=$(aws --endpoint-url "$MINIO_ENDPOINT" s3api head-object --bucket "$SRC_BUCKET" --key secret/encrypted.txt --query ServerSideEncryption --output text)
[ "$src_sse" = "AES256" ] || { echo "MinIO did not encrypt secret/encrypted.txt with AES256 (got: $src_sse)" >&2; exit 1; }

# 7. Bucket policy
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-bucket-policy --bucket "$SRC_BUCKET" \
  --policy '{"Version":"2012-10-17","Statement":[{"Sid":"AllowPublicReadPrefix","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::mig-src/public/*"}]}'

# 8. Lifecycle configuration
aws --endpoint-url "$MINIO_ENDPOINT" s3api put-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" \
  --lifecycle-configuration '{"Rules":[{"ID":"expire-tmp","Filter":{"Prefix":"tmp/"},"Status":"Enabled","Expiration":{"Days":30}}]}'

echo "=== Running extracted migration commands verbatim from docs/migrate-from-minio.md ==="
run_extracted_block "$DEFAULT_DOC" "$WORK_DIR/exec"

echo "=== Comparing every object, ETag, metadata, header, tag, SSE-S3, policy, lifecycle, and version count ==="
python3 - "$MINIO_ENDPOINT" "$AWANFS_ENDPOINT" "$SRC_BUCKET" "$DST_BUCKET" "$WORK_DIR" <<'PY'
import hashlib
import json
import os
import subprocess
import sys

minio_ep, awanfs_ep, src_bkt, dst_bkt, work_dir = sys.argv[1:6]


def s3(endpoint, *args):
    cmd = ["aws", "--endpoint-url", endpoint, "s3api", *args]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr}")
    return res.stdout


def s3_json(endpoint, *args):
    out = s3(endpoint, *args, "--output", "json")
    return json.loads(out) if out.strip() else {}


src_objs = s3_json(minio_ep, "list-objects-v2", "--bucket", src_bkt).get("Contents", [])
dst_objs = s3_json(awanfs_ep, "list-objects-v2", "--bucket", dst_bkt).get("Contents", [])

src_keys = sorted(o["Key"] for o in src_objs)
dst_keys = sorted(o["Key"] for o in dst_objs)
assert src_keys == dst_keys, f"key set mismatch: src={src_keys} dst={dst_keys}"
assert len(src_keys) == 6, f"expected 6 live keys, got {len(src_keys)}: {src_keys}"
print(f"ok    live objects count: {len(dst_keys)}/{len(src_keys)} keys match ({', '.join(dst_keys)})")

bytes_checked = 0
single_etag_checked = 0
multipart_checked = 0

for idx, key in enumerate(src_keys):
    src_file = os.path.join(work_dir, f"cmp_src_{idx}")
    dst_file = os.path.join(work_dir, f"cmp_dst_{idx}")
    s3(minio_ep, "get-object", "--bucket", src_bkt, "--key", key, src_file)
    s3(awanfs_ep, "get-object", "--bucket", dst_bkt, "--key", key, dst_file)

    with open(src_file, "rb") as fs, open(dst_file, "rb") as fd:
        bs = fs.read()
        bd = fd.read()
    assert bs == bd, f"byte mismatch on {key}: src={len(bs)} dst={len(bd)}"
    bytes_checked += 1

    src_head = s3_json(minio_ep, "head-object", "--bucket", src_bkt, "--key", key)
    dst_head = s3_json(awanfs_ep, "head-object", "--bucket", dst_bkt, "--key", key)
    src_etag = src_head["ETag"].strip('"')
    dst_etag = dst_head["ETag"].strip('"')
    if "-" not in src_etag:
        want_md5 = hashlib.md5(bs).hexdigest()
        assert src_etag == want_md5 and dst_etag == want_md5, (
            f"single-part ETag mismatch on {key}: src={src_etag} dst={dst_etag} md5={want_md5}"
        )
        single_etag_checked += 1
    else:
        assert len(bd) == 20 * 1024 * 1024, f"unexpected multipart size on {key}: {len(bd)}"
        multipart_checked += 1

print(f"ok    object bytes: {bytes_checked}/{len(src_keys)} byte-identical (multipart >=20MiB objects: {multipart_checked})")
print(f"ok    single-part ETags: {single_etag_checked}/{single_etag_checked} MD5 ETags match")

# User metadata + Content-Type + Cache-Control
meta_key = "meta/headers.json"
src_mh = s3_json(minio_ep, "head-object", "--bucket", src_bkt, "--key", meta_key)
dst_mh = s3_json(awanfs_ep, "head-object", "--bucket", dst_bkt, "--key", meta_key)
assert dst_mh.get("ContentType") == src_mh.get("ContentType") == "application/json", (
    f"Content-Type mismatch: src={src_mh.get('ContentType')!r} dst={dst_mh.get('ContentType')!r}"
)
assert dst_mh.get("CacheControl") == src_mh.get("CacheControl") == "max-age=3600, public", (
    f"Cache-Control mismatch: src={src_mh.get('CacheControl')!r} dst={dst_mh.get('CacheControl')!r}"
)
src_user_meta = src_mh.get("Metadata", {})
dst_user_meta = dst_mh.get("Metadata", {})
assert src_user_meta == {"author": "iskandar", "project": "awanfs"}, f"unexpected src metadata: {src_user_meta}"
for mk, mv in src_user_meta.items():
    assert dst_user_meta.get(mk) == mv, (
        f"user metadata mismatch for key {mk!r}: src={mv!r} dst={dst_user_meta.get(mk)!r} (all dst={dst_user_meta})"
    )
print(
    f"ok    metadata & headers ({meta_key}): Content-Type={dst_mh['ContentType']!r}, "
    f"Cache-Control={dst_mh['CacheControl']!r}, user metadata keys={len(src_user_meta)}/{len(src_user_meta)}"
)

# Tags across all live objects
tags_checked = 0
tag_pairs_checked = 0
for key in src_keys:
    src_tags = sorted(
        (t["Key"], t["Value"])
        for t in s3_json(minio_ep, "get-object-tagging", "--bucket", src_bkt, "--key", key).get("TagSet", [])
    )
    dst_tags = sorted(
        (t["Key"], t["Value"])
        for t in s3_json(awanfs_ep, "get-object-tagging", "--bucket", dst_bkt, "--key", key).get("TagSet", [])
    )
    assert src_tags == dst_tags, f"tag mismatch on {key}: src={src_tags} dst={dst_tags}"
    tags_checked += 1
    tag_pairs_checked += len(src_tags)
assert tag_pairs_checked == 2, f"expected 2 tag pairs total, got {tag_pairs_checked}"
print(f"ok    object tags: {tags_checked}/{len(src_keys)} objects match ({tag_pairs_checked} tag pairs)")

# SSE-S3 readability & encryption
sse_key = "secret/encrypted.txt"
dst_sse_head = s3_json(awanfs_ep, "head-object", "--bucket", dst_bkt, "--key", sse_key)
assert dst_sse_head.get("ServerSideEncryption") == "AES256", (
    f"SSE-S3 missing on destination {sse_key}: {dst_sse_head.get('ServerSideEncryption')!r}"
)
dst_bkt_enc = s3_json(awanfs_ep, "get-bucket-encryption", "--bucket", dst_bkt)
enc_rules = dst_bkt_enc.get("ServerSideEncryptionConfiguration", {}).get("Rules", [])
assert enc_rules and enc_rules[0]["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] == "AES256", (
    f"unexpected bucket encryption on dst: {dst_bkt_enc}"
)
print("ok    SSE-S3 encryption & readability: 1/1 SSE-S3 object encrypted (AES256) and readable")

# Bucket policy
src_pol = json.loads(s3_json(minio_ep, "get-bucket-policy", "--bucket", src_bkt)["Policy"])
dst_pol = json.loads(s3_json(awanfs_ep, "get-bucket-policy", "--bucket", dst_bkt)["Policy"])
assert src_pol == dst_pol, f"bucket policy mismatch: src={src_pol} dst={dst_pol}"
print(f"ok    bucket policy: {len(dst_pol.get('Statement', []))}/{len(src_pol.get('Statement', []))} statements match")

# Lifecycle rules
src_lc = s3_json(minio_ep, "get-bucket-lifecycle-configuration", "--bucket", src_bkt).get("Rules", [])
dst_lc = s3_json(awanfs_ep, "get-bucket-lifecycle-configuration", "--bucket", dst_bkt).get("Rules", [])
assert len(src_lc) == len(dst_lc) == 1, f"lifecycle rule count mismatch: src={src_lc} dst={dst_lc}"
for field in ("ID", "Status", "Filter", "Expiration"):
    assert src_lc[0].get(field) == dst_lc[0].get(field), (
        f"lifecycle rule field {field} mismatch: src={src_lc[0]} dst={dst_lc[0]}"
    )
print(f"ok    lifecycle rules: {len(dst_lc)}/{len(src_lc)} rules match (ID={dst_lc[0]['ID']!r})")

# Versioning status & version counts (latest live versions only, as documented)
src_ver_status = s3_json(minio_ep, "get-bucket-versioning", "--bucket", src_bkt).get("Status")
dst_ver_status = s3_json(awanfs_ep, "get-bucket-versioning", "--bucket", dst_bkt).get("Status")
assert src_ver_status == dst_ver_status == "Enabled", f"versioning status mismatch: src={src_ver_status} dst={dst_ver_status}"

src_all_ver = s3_json(minio_ep, "list-object-versions", "--bucket", src_bkt)
dst_all_ver = s3_json(awanfs_ep, "list-object-versions", "--bucket", dst_bkt)
src_hist = [v for v in src_all_ver.get("Versions", []) if v["Key"] == "ver/history.txt"]
dst_hist = [v for v in dst_all_ver.get("Versions", []) if v["Key"] == "ver/history.txt"]
src_dms = src_all_ver.get("DeleteMarkers", [])
dst_dms = dst_all_ver.get("DeleteMarkers", [])
assert len(src_hist) == 2 and len(dst_hist) == 1, (
    f"unexpected version counts for ver/history.txt: src={len(src_hist)} dst={len(dst_hist)}"
)
assert len(src_dms) == 1 and len(dst_dms) == 0, (
    f"unexpected delete marker counts: src={len(src_dms)} dst={len(dst_dms)}"
)
assert len(dst_all_ver.get("Versions", [])) == len(dst_keys), (
    f"expected 1 current version per live key on dst: versions={len(dst_all_ver.get('Versions', []))} keys={len(dst_keys)}"
)
print(
    f"ok    versioning & version counts (latest-only documented): status={dst_ver_status}, "
    f"dst current versions={len(dst_all_ver.get('Versions', []))} (src total versions={len(src_all_ver.get('Versions', []))}, "
    f"src delete markers={len(src_dms)}, dst delete markers={len(dst_dms)})"
)
PY

FAILED=0
echo "=== MinIO -> AwanFS migration verification PASSED ==="
