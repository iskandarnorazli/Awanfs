#!/usr/bin/env bash
# Verifies Garage (v2.5.0), SeaweedFS (4.54), and RustFS (1.0.5) -> AwanFS bucket migrations
# using the verbatim commands in docs/migrate-from-s3-stores.md (#732).
# Modes:
#   bash scripts/verify_store_migrations.sh                             Run full end-to-end verification for all 3 stores
#   bash scripts/verify_store_migrations.sh --extract STORE [DOC]       Print JSON array of commands in migrate-<STORE>
#   bash scripts/verify_store_migrations.sh --check-executed STORE DOC LOG
#                                                                       Assert every migrate-<STORE> command is in LOG
#   bash scripts/verify_store_migrations.sh --run-block STORE [DOC]     Run extracted migrate-<STORE> commands and check coverage
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEFAULT_DOC="$ROOT/docs/migrate-from-s3-stores.md"
GARAGE_RELEASE="${GARAGE_RELEASE:-v2.5.0}"
SEAWEEDFS_RELEASE="${SEAWEEDFS_RELEASE:-4.54}"
RUSTFS_RELEASE="${RUSTFS_RELEASE:-1.0.5}"
RCLONE_RELEASE="${RCLONE_RELEASE:-v1.69.1}"

validate_store() {
  case "${1:-}" in
    garage|seaweedfs|rustfs) return 0 ;;
    *)
      echo "unknown store '${1:-}' (expected: garage, seaweedfs, rustfs)" >&2
      return 2
      ;;
  esac
}

extract_commands() {
  local store="$1"
  local doc="$2"
  validate_store "$store"
  python3 - "$store" "$doc" <<'PY'
import json
import sys

store, doc_path = sys.argv[1], sys.argv[2]
START = f"<!-- awanfs:migrate-{store}:start -->"
END = f"<!-- awanfs:migrate-{store}:end -->"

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
    print(f"missing migrate-{store} markers ({START} .. {END}) in {doc_path}", file=sys.stderr)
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
    print(f"unclosed code fence inside migrate-{store} in {doc_path}", file=sys.stderr)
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
    print(f"no commands found inside migrate-{store} in {doc_path}", file=sys.stderr)
    sys.exit(1)

print(json.dumps(commands))
PY
}

check_executed() {
  local store="$1"
  local doc="$2"
  local executed_json="$3"
  validate_store "$store"
  python3 - "$store" "$doc" "$executed_json" "$(extract_commands "$store" "$doc")" <<'PY'
import json
import sys

store, doc_path, exec_path, expected_raw = sys.argv[1:5]
expected = json.loads(expected_raw)
with open(exec_path, encoding="utf-8") as fh:
    executed = json.load(fh)

if not isinstance(executed, list):
    print(f"executed log {exec_path} is not a JSON list", file=sys.stderr)
    sys.exit(1)

missing = [cmd for i, cmd in enumerate(expected) if i >= len(executed) or executed[i] != cmd]
if missing or len(executed) != len(expected):
    print(
        f"FAIL: not every migrate-{store} command from {doc_path} was executed "
        f"(executed {len(executed)}/{len(expected)})",
        file=sys.stderr,
    )
    for m in missing:
        print(f"  unexecuted or mismatched command: {m}", file=sys.stderr)
    sys.exit(1)

print(f"ok    {store}: block coverage: {len(executed)}/{len(expected)} commands executed verbatim")
PY
}

run_extracted_block() {
  local store="$1"
  local doc="$2"
  local work_tmp="${3:-}"
  validate_store "$store"
  local own_tmp=0
  if [ -z "$work_tmp" ]; then
    work_tmp="$(mktemp -d)"
    own_tmp=1
  else
    mkdir -p "$work_tmp"
  fi
  local extracted_json="$work_tmp/extracted_${store}.json"
  local executed_json="$work_tmp/executed_${store}.json"
  extract_commands "$store" "$doc" > "$extracted_json"
  printf '[]\n' > "$executed_json"

  local count
  count=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))))' "$extracted_json")
  local i=0
  local rc=0
  while [ "$i" -lt "$count" ]; do
    local cmd
    cmd=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[int(sys.argv[2])])' "$extracted_json" "$i")
    echo "[migrate-${store} $((i + 1))/$count] $cmd"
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
      echo "FAIL  migrate-${store} command $((i + 1)) exited $rc: $cmd" >&2
      break
    fi
    i=$((i + 1))
  done

  if ! check_executed "$store" "$doc" "$executed_json"; then
    rc=1
  fi
  if [ "$own_tmp" -eq 1 ]; then
    rm -rf "$work_tmp"
  fi
  return "$rc"
}

case "${1:-}" in
  --extract)
    [ $# -ge 2 ] || { echo "usage: $0 --extract STORE [DOC]" >&2; exit 2; }
    extract_commands "$2" "${3:-$DEFAULT_DOC}"
    exit 0
    ;;
  --check-executed)
    [ $# -ge 4 ] || { echo "usage: $0 --check-executed STORE DOC EXECUTED_JSON" >&2; exit 2; }
    check_executed "$2" "$3" "$4"
    exit 0
    ;;
  --run-block)
    [ $# -ge 2 ] || { echo "usage: $0 --run-block STORE [DOC]" >&2; exit 2; }
    run_extracted_block "$2" "${3:-$DEFAULT_DOC}"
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

fetch_garage() {
  local dest="$ROOT/.tmp/garage/garage"
  if [ -n "${GARAGE_BIN:-}" ] && [ -x "${GARAGE_BIN}" ]; then
    echo "$GARAGE_BIN"
    return 0
  fi
  if [ -x "$dest" ]; then
    echo "$dest"
    return 0
  fi
  if command -v garage >/dev/null 2>&1; then
    command -v garage
    return 0
  fi
  python3 "$ROOT/benchmarks/fetch_garage.py" --tag "$GARAGE_RELEASE" >&2
  [ -x "$dest" ] || { echo "unable to fetch Garage $GARAGE_RELEASE" >&2; return 2; }
  echo "$dest"
}

fetch_seaweedfs() {
  local dest="$ROOT/.tmp/seaweedfs/weed"
  if [ -n "${SEAWEEDFS_BIN:-}" ] && [ -x "${SEAWEEDFS_BIN}" ]; then
    echo "$SEAWEEDFS_BIN"
    return 0
  fi
  if [ -x "$dest" ]; then
    echo "$dest"
    return 0
  fi
  if command -v weed >/dev/null 2>&1; then
    command -v weed
    return 0
  fi
  python3 "$ROOT/benchmarks/fetch_seaweedfs.py" --tag "$SEAWEEDFS_RELEASE" >&2
  [ -x "$dest" ] || { echo "unable to fetch SeaweedFS $SEAWEEDFS_RELEASE" >&2; return 2; }
  echo "$dest"
}

fetch_rustfs() {
  local dest="$ROOT/.tmp/rustfs/rustfs"
  if [ -n "${RUSTFS_BIN:-}" ] && [ -x "${RUSTFS_BIN}" ]; then
    echo "$RUSTFS_BIN"
    return 0
  fi
  if [ -x "$dest" ]; then
    echo "$dest"
    return 0
  fi
  if command -v rustfs >/dev/null 2>&1; then
    command -v rustfs
    return 0
  fi
  python3 "$ROOT/benchmarks/fetch_rustfs.py" --tag "$RUSTFS_RELEASE" >&2
  [ -x "$dest" ] || { echo "unable to fetch RustFS $RUSTFS_RELEASE" >&2; return 2; }
  echo "$dest"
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
GARAGE_BIN="$(fetch_garage)"
SEAWEEDFS_BIN="$(fetch_seaweedfs)"
RUSTFS_BIN="$(fetch_rustfs)"
RCLONE_BIN="$(fetch_rclone)"
export PATH="$(dirname "$RCLONE_BIN"):$PATH"

echo "awanfs:    $("$AWANFS_BIN" --version 2>&1 || true)"
echo "garage:    $("$GARAGE_BIN" --version 2>&1 | head -n 1 || true)"
echo "seaweedfs: $("$SEAWEEDFS_BIN" version 2>&1 | head -n 1 || true)"
echo "rustfs:    $("$RUSTFS_BIN" --version 2>&1 | head -n 1 || true)"
echo "rclone:    $(rclone --version 2>&1 | head -n 1)"

BASE_DIR="$(mktemp -d)"
LOG_DIR="$BASE_DIR/logs"
mkdir -p "$LOG_DIR"

ACTIVE_SRC_PID=""
ACTIVE_AWANFS_PID=""
ACTIVE_STORE=""
FAILED=1

stop_child() {
  local pid="${1:-}"
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  local rc=$?
  stop_child "$ACTIVE_SRC_PID"
  stop_child "$ACTIVE_AWANFS_PID"
  ACTIVE_SRC_PID=""
  ACTIVE_AWANFS_PID=""
  if [ "$rc" -ne 0 ] || [ "$FAILED" -ne 0 ]; then
    if [ -n "$ACTIVE_STORE" ]; then
      echo "--- ${ACTIVE_STORE} log tail ---" >&2
      tail -n 40 "$LOG_DIR/${ACTIVE_STORE}.log" 2>/dev/null >&2 || true
      echo "--- AwanFS (${ACTIVE_STORE}) log tail ---" >&2
      tail -n 40 "$LOG_DIR/awanfs-${ACTIVE_STORE}.log" 2>/dev/null >&2 || true
    fi
  fi
  rm -rf "$BASE_DIR"
}
trap cleanup EXIT

free_ports() {
  python3 - "$1" <<'PY'
import socket, sys
n = int(sys.argv[1])
socks = []
ports = []
for _ in range(n):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    socks.append(s)
    ports.append(str(s.getsockname()[1]))
for s in socks:
    s.close()
print(" ".join(ports))
PY
}

export AWS_PAGER=""
export AWANFS_ACCESS_KEY="awanfsadmin"
export AWANFS_SECRET_KEY="awanfsadminsecret"
export AWS_ACCESS_KEY_ID="$AWANFS_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$AWANFS_SECRET_KEY"
export AWS_DEFAULT_REGION="us-east-1"

seed_common_and_optional_fixtures() {
  local store="$1"
  local ep="$2"
  local ak="$3"
  local sk="$4"
  local region="$5"
  local bucket="$6"
  local wdir="$7"
  local expect_tags="$8"
  local expect_policy="$9"
  local expect_lifecycle="${10}"
  local expect_versioning="${11}"

  local s3_env=(env AWS_ACCESS_KEY_ID="$ak" AWS_SECRET_ACCESS_KEY="$sk" AWS_DEFAULT_REGION="$region")

  if [ "$expect_versioning" = "1" ]; then
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-bucket-versioning --bucket "$bucket" --versioning-configuration Status=Enabled
  fi

  # 1. Plain object
  printf 'hello plain object from %s\n' "$store" > "$wdir/plain.txt"
  "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object --bucket "$bucket" --key plain.txt --body "$wdir/plain.txt" >/dev/null

  # 2. 20 MiB multipart object (two 10 MiB parts)
  python3 - "$wdir/part1.bin" "$wdir/part2.bin" <<'PY'
import sys
p1 = (b"AWANFS-MP-PART1-" * ((10 * 1024 * 1024) // 16))
p2 = (b"AWANFS-MP-PART2-" * ((10 * 1024 * 1024) // 16))
assert len(p1) == 10 * 1024 * 1024 and len(p2) == 10 * 1024 * 1024
open(sys.argv[1], "wb").write(p1)
open(sys.argv[2], "wb").write(p2)
PY
  local mp_uid mp_e1 mp_e2
  mp_uid=$("${s3_env[@]}" aws --endpoint-url "$ep" s3api create-multipart-upload --bucket "$bucket" --key big/multipart-20m.bin --query UploadId --output text)
  mp_e1=$("${s3_env[@]}" aws --endpoint-url "$ep" s3api upload-part --bucket "$bucket" --key big/multipart-20m.bin --part-number 1 --upload-id "$mp_uid" --body "$wdir/part1.bin" --query ETag --output text)
  mp_e2=$("${s3_env[@]}" aws --endpoint-url "$ep" s3api upload-part --bucket "$bucket" --key big/multipart-20m.bin --part-number 2 --upload-id "$mp_uid" --body "$wdir/part2.bin" --query ETag --output text)
  "${s3_env[@]}" aws --endpoint-url "$ep" s3api complete-multipart-upload --bucket "$bucket" --key big/multipart-20m.bin --upload-id "$mp_uid" --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$mp_e1},{\"PartNumber\":2,\"ETag\":$mp_e2}]}" >/dev/null

  # 3. User metadata + Content-Type + Cache-Control
  printf '{"store":"%s","migrated":true}\n' "$store" > "$wdir/headers.json"
  "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object --bucket "$bucket" --key meta/headers.json --body "$wdir/headers.json" \
    --content-type "application/json" --cache-control "max-age=3600, public" --metadata "author=iskandar,project=awanfs" >/dev/null

  # 4. Versioned key + delete marker (when supported)
  if [ "$expect_versioning" = "1" ]; then
    printf 'version-1-superseded\n' > "$wdir/ver1.txt"
    printf 'version-2-current\n' > "$wdir/ver2.txt"
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object --bucket "$bucket" --key ver/history.txt --body "$wdir/ver1.txt" >/dev/null
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object --bucket "$bucket" --key ver/history.txt --body "$wdir/ver2.txt" >/dev/null
    printf 'to-be-deleted\n' > "$wdir/del.txt"
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object --bucket "$bucket" --key ver/deleted.txt --body "$wdir/del.txt" >/dev/null
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api delete-object --bucket "$bucket" --key ver/deleted.txt >/dev/null
  fi

  # 5. Tagged object (when supported)
  if [ "$expect_tags" = "1" ]; then
    printf 'tagged object payload\n' > "$wdir/tagged.txt"
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object --bucket "$bucket" --key tagged/item.txt --body "$wdir/tagged.txt" --tagging "env=prod&team=storage" >/dev/null
  else
    if "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-object-tagging --bucket "$bucket" --key plain.txt --tagging '{"TagSet":[{"Key":"k","Value":"v"}]}' >/dev/null 2>&1; then
      echo "unexpectedly succeeded putting object tags on ${store}; update guide & verifier" >&2
      return 1
    fi
  fi

  # 6. Bucket policy (when supported)
  if [ "$expect_policy" = "1" ]; then
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-bucket-policy --bucket "$bucket" \
      --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"AllowPublicReadPrefix\",\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::${bucket}/public/*\"}]}"
  else
    if "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-bucket-policy --bucket "$bucket" \
      --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"AllowPublicReadPrefix\",\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::${bucket}/public/*\"}]}" >/dev/null 2>&1; then
      echo "unexpectedly succeeded putting bucket policy on ${store}; update guide & verifier" >&2
      return 1
    fi
  fi

  # 7. Bucket lifecycle (when supported)
  if [ "$expect_lifecycle" = "1" ]; then
    "${s3_env[@]}" aws --endpoint-url "$ep" s3api put-bucket-lifecycle-configuration --bucket "$bucket" \
      --lifecycle-configuration '{"Rules":[{"ID":"expire-tmp","Filter":{"Prefix":"tmp/"},"Status":"Enabled","Expiration":{"Days":30}}]}'
  fi
}

compare_store_migration() {
  local store="$1"
  local src_ep="$2"
  local src_ak="$3"
  local src_sk="$4"
  local src_region="$5"
  local dst_ep="$6"
  local src_bkt="$7"
  local dst_bkt="$8"
  local wdir="$9"
  local expect_tags="${10}"
  local expect_policy="${11}"
  local expect_lifecycle="${12}"
  local expect_versioning="${13}"

  python3 - "$store" "$src_ep" "$src_ak" "$src_sk" "$src_region" "$dst_ep" "$src_bkt" "$dst_bkt" "$wdir" \
    "$expect_tags" "$expect_policy" "$expect_lifecycle" "$expect_versioning" <<'PY'
import hashlib
import json
import os
import subprocess
import sys

(
    store,
    src_ep,
    src_ak,
    src_sk,
    src_region,
    dst_ep,
    src_bkt,
    dst_bkt,
    work_dir,
    expect_tags,
    expect_policy,
    expect_lifecycle,
    expect_versioning,
) = sys.argv[1:14]

expect_tags = expect_tags == "1"
expect_policy = expect_policy == "1"
expect_lifecycle = expect_lifecycle == "1"
expect_versioning = expect_versioning == "1"

src_env = os.environ.copy()
src_env["AWS_ACCESS_KEY_ID"] = src_ak
src_env["AWS_SECRET_ACCESS_KEY"] = src_sk
src_env["AWS_DEFAULT_REGION"] = src_region

dst_env = os.environ.copy()


def s3(endpoint, env, *args):
    cmd = ["aws", "--endpoint-url", endpoint, "s3api", *args]
    res = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"command failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr}")
    return res.stdout


def s3_json(endpoint, env, *args):
    out = s3(endpoint, env, *args, "--output", "json")
    return json.loads(out) if out.strip() else {}


src_objs = s3_json(src_ep, src_env, "list-objects-v2", "--bucket", src_bkt).get("Contents", [])
dst_objs = s3_json(dst_ep, dst_env, "list-objects-v2", "--bucket", dst_bkt).get("Contents", [])

src_keys = sorted(o["Key"] for o in src_objs)
dst_keys = sorted(o["Key"] for o in dst_objs)
assert src_keys == dst_keys, f"{store}: key set mismatch: src={src_keys} dst={dst_keys}"
expected_count = 3 + (1 if expect_versioning else 0) + (1 if expect_tags else 0)
assert len(src_keys) == expected_count, (
    f"{store}: expected {expected_count} live keys, got {len(src_keys)}: {src_keys}"
)
print(f"ok {store}: live objects: {len(dst_keys)}/{len(src_keys)} keys match ({', '.join(dst_keys)})")

bytes_checked = 0
single_etag_checked = 0
multipart_checked = 0

for idx, key in enumerate(src_keys):
    src_file = os.path.join(work_dir, f"cmp_src_{idx}")
    dst_file = os.path.join(work_dir, f"cmp_dst_{idx}")
    s3(src_ep, src_env, "get-object", "--bucket", src_bkt, "--key", key, src_file)
    s3(dst_ep, dst_env, "get-object", "--bucket", dst_bkt, "--key", key, dst_file)

    with open(src_file, "rb") as fs, open(dst_file, "rb") as fd:
        bs = fs.read()
        bd = fd.read()
    assert bs == bd, f"{store}: byte mismatch on {key}: src={len(bs)} dst={len(bd)}"
    bytes_checked += 1

    src_head = s3_json(src_ep, src_env, "head-object", "--bucket", src_bkt, "--key", key)
    dst_head = s3_json(dst_ep, dst_env, "head-object", "--bucket", dst_bkt, "--key", key)
    src_etag = src_head["ETag"].strip('"')
    dst_etag = dst_head["ETag"].strip('"')
    if "-" not in src_etag:
        want_md5 = hashlib.md5(bs).hexdigest()
        assert src_etag == want_md5 and dst_etag == want_md5, (
            f"{store}: single-part ETag mismatch on {key}: src={src_etag} dst={dst_etag} md5={want_md5}"
        )
        single_etag_checked += 1
    else:
        assert len(bd) == 20 * 1024 * 1024, f"{store}: unexpected multipart size on {key}: {len(bd)}"
        multipart_checked += 1

print(f"ok {store}: object bytes: {bytes_checked}/{len(src_keys)} byte-identical (multipart >=20MiB: {multipart_checked})")
print(f"ok {store}: single-part ETags: {single_etag_checked}/{single_etag_checked} MD5 ETags match")

# User metadata + Content-Type + Cache-Control
meta_key = "meta/headers.json"
src_mh = s3_json(src_ep, src_env, "head-object", "--bucket", src_bkt, "--key", meta_key)
dst_mh = s3_json(dst_ep, dst_env, "head-object", "--bucket", dst_bkt, "--key", meta_key)
assert dst_mh.get("ContentType") == src_mh.get("ContentType") == "application/json", (
    f"{store}: Content-Type mismatch: src={src_mh.get('ContentType')!r} dst={dst_mh.get('ContentType')!r}"
)
assert dst_mh.get("CacheControl") == src_mh.get("CacheControl") == "max-age=3600, public", (
    f"{store}: Cache-Control mismatch: src={src_mh.get('CacheControl')!r} dst={dst_mh.get('CacheControl')!r}"
)
src_user_meta = {k.lower(): v for k, v in src_mh.get("Metadata", {}).items()}
dst_user_meta = {k.lower(): v for k, v in dst_mh.get("Metadata", {}).items()}
assert src_user_meta == {"author": "iskandar", "project": "awanfs"}, (
    f"{store}: unexpected src metadata: {src_user_meta}"
)
for mk, mv in src_user_meta.items():
    assert dst_user_meta.get(mk) == mv, (
        f"{store}: user metadata mismatch for key {mk!r}: src={mv!r} dst={dst_user_meta.get(mk)!r} (all dst={dst_user_meta})"
    )
print(
    f"ok {store}: metadata & headers ({meta_key}): Content-Type={dst_mh['ContentType']!r}, "
    f"Cache-Control={dst_mh['CacheControl']!r}, user metadata={len(src_user_meta)}/{len(src_user_meta)}"
)

# Tags
if expect_tags:
    tags_checked = 0
    tag_pairs_checked = 0
    for key in src_keys:
        src_tags = sorted(
            (t["Key"], t["Value"])
            for t in s3_json(src_ep, src_env, "get-object-tagging", "--bucket", src_bkt, "--key", key).get("TagSet", [])
        )
        dst_tags = sorted(
            (t["Key"], t["Value"])
            for t in s3_json(dst_ep, dst_env, "get-object-tagging", "--bucket", dst_bkt, "--key", key).get("TagSet", [])
        )
        assert src_tags == dst_tags, f"{store}: tag mismatch on {key}: src={src_tags} dst={dst_tags}"
        tags_checked += 1
        tag_pairs_checked += len(src_tags)
    assert tag_pairs_checked == 2, f"{store}: expected 2 tag pairs total, got {tag_pairs_checked}"
    print(f"ok {store}: object tags: {tags_checked}/{len(src_keys)} objects match ({tag_pairs_checked} tag pairs)")
else:
    print(f"ok {store}: object tags: not supported by source")

# Bucket policy
if expect_policy:
    src_pol = json.loads(s3_json(src_ep, src_env, "get-bucket-policy", "--bucket", src_bkt)["Policy"])
    dst_pol = json.loads(s3_json(dst_ep, dst_env, "get-bucket-policy", "--bucket", dst_bkt)["Policy"])
    assert src_pol == dst_pol, f"{store}: bucket policy mismatch: src={src_pol} dst={dst_pol}"
    print(f"ok {store}: bucket policy: {len(dst_pol.get('Statement', []))}/{len(src_pol.get('Statement', []))} statements match")
else:
    print(f"ok {store}: bucket policy: not supported by source")

# Lifecycle rules
if expect_lifecycle:
    src_lc = s3_json(src_ep, src_env, "get-bucket-lifecycle-configuration", "--bucket", src_bkt).get("Rules", [])
    dst_lc = s3_json(dst_ep, dst_env, "get-bucket-lifecycle-configuration", "--bucket", dst_bkt).get("Rules", [])
    assert len(src_lc) == len(dst_lc) == 1, f"{store}: lifecycle rule count mismatch: src={src_lc} dst={dst_lc}"
    for field in ("ID", "Status", "Filter", "Expiration"):
        assert src_lc[0].get(field) == dst_lc[0].get(field), (
            f"{store}: lifecycle rule field {field} mismatch: src={src_lc[0]} dst={dst_lc[0]}"
        )
    print(f"ok {store}: lifecycle rules: {len(dst_lc)}/{len(src_lc)} rules match (ID={dst_lc[0]['ID']!r})")
else:
    print(f"ok {store}: lifecycle rules: not supported by source")

# Versioning
if expect_versioning:
    src_ver_status = s3_json(src_ep, src_env, "get-bucket-versioning", "--bucket", src_bkt).get("Status")
    dst_ver_status = s3_json(dst_ep, dst_env, "get-bucket-versioning", "--bucket", dst_bkt).get("Status")
    assert src_ver_status == dst_ver_status == "Enabled", (
        f"{store}: versioning status mismatch: src={src_ver_status} dst={dst_ver_status}"
    )
    src_all_ver = s3_json(src_ep, src_env, "list-object-versions", "--bucket", src_bkt)
    dst_all_ver = s3_json(dst_ep, dst_env, "list-object-versions", "--bucket", dst_bkt)
    src_hist = [v for v in src_all_ver.get("Versions", []) if v["Key"] == "ver/history.txt"]
    dst_hist = [v for v in dst_all_ver.get("Versions", []) if v["Key"] == "ver/history.txt"]
    src_dms = src_all_ver.get("DeleteMarkers", [])
    dst_dms = dst_all_ver.get("DeleteMarkers", [])
    assert len(src_hist) == 2 and len(dst_hist) == 1, (
        f"{store}: unexpected version counts for ver/history.txt: src={len(src_hist)} dst={len(dst_hist)}"
    )
    assert len(src_dms) == 1 and len(dst_dms) == 0, (
        f"{store}: unexpected delete marker counts: src={len(src_dms)} dst={len(dst_dms)}"
    )
    assert len(dst_all_ver.get("Versions", [])) == len(dst_keys), (
        f"{store}: expected 1 current version per live key on dst: versions={len(dst_all_ver.get('Versions', []))} keys={len(dst_keys)}"
    )
    print(
        f"ok {store}: versioning (latest-only documented): {len(dst_all_ver.get('Versions', []))}/{len(dst_keys)} "
        f"current versions match (status={dst_ver_status}, src versions={len(src_all_ver.get('Versions', []))}, "
        f"src delete markers={len(src_dms)}, dst delete markers={len(dst_dms)})"
    )
else:
    print(f"ok {store}: versioning: not supported by source")
PY
}

start_awanfs_for_store() {
  local store="$1"
  local port="$2"
  local data_dir="$3"
  mkdir -p "$data_dir"
  AWANFS_ACCESS_KEY="$AWANFS_ACCESS_KEY" \
  AWANFS_SECRET_KEY="$AWANFS_SECRET_KEY" \
    "$AWANFS_BIN" --port "$port" --data-dir "$data_dir" \
    >"$LOG_DIR/awanfs-${store}.log" 2>&1 &
  ACTIVE_AWANFS_PID=$!

  local ready=0
  for _ in $(seq 1 120); do
    if curl -sf "http://127.0.0.1:${port}/_awanfs/health/ready" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.1
  done
  [ "$ready" -eq 1 ] || { echo "AwanFS (${store}) failed to start" >&2; return 1; }
}

run_garage_migration() {
  ACTIVE_STORE="garage"
  echo "=== [1/3] Verifying Garage (${GARAGE_RELEASE}) -> AwanFS ==="
  local wdir="$BASE_DIR/garage"
  local meta_dir="$wdir/meta"
  local data_dir="$wdir/data"
  local awanfs_dir="$wdir/awanfs-data"
  mkdir -p "$meta_dir" "$data_dir" "$wdir/exec"

  read -r GARAGE_PORT GARAGE_RPC_PORT AWANFS_PORT <<<"$(free_ports 3)"
  export GARAGE_ENDPOINT="http://127.0.0.1:${GARAGE_PORT}"
  export GARAGE_REGION="garage"
  export GARAGE_ACCESS_KEY_ID="GK$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
  export GARAGE_SECRET_ACCESS_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
  export AWANFS_ENDPOINT="http://127.0.0.1:${AWANFS_PORT}"
  export SRC_BUCKET="mig-garage-src"
  export DST_BUCKET="mig-garage-src"
  export WORK_DIR="$wdir"

  local rpc_secret
  rpc_secret="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
  cat > "$wdir/garage.toml" <<EOF
metadata_dir = "${meta_dir}"
data_dir = "${data_dir}"
replication_factor = 1
rpc_bind_addr = "127.0.0.1:${GARAGE_RPC_PORT}"
rpc_public_addr = "127.0.0.1:${GARAGE_RPC_PORT}"
rpc_secret = "${rpc_secret}"

[s3_api]
s3_region = "garage"
api_bind_addr = "127.0.0.1:${GARAGE_PORT}"
EOF

  GARAGE_DEFAULT_ACCESS_KEY="$GARAGE_ACCESS_KEY_ID" \
  GARAGE_DEFAULT_SECRET_KEY="$GARAGE_SECRET_ACCESS_KEY" \
  GARAGE_DEFAULT_BUCKET="$SRC_BUCKET" \
    "$GARAGE_BIN" -c "$wdir/garage.toml" server --single-node --default-bucket \
    >"$LOG_DIR/garage.log" 2>&1 &
  ACTIVE_SRC_PID=$!

  local ready=0
  for _ in $(seq 1 150); do
    if AWS_ACCESS_KEY_ID="$GARAGE_ACCESS_KEY_ID" \
       AWS_SECRET_ACCESS_KEY="$GARAGE_SECRET_ACCESS_KEY" \
       AWS_DEFAULT_REGION="$GARAGE_REGION" \
       aws --endpoint-url "$GARAGE_ENDPOINT" s3api list-objects-v2 --bucket "$SRC_BUCKET" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.2
  done
  [ "$ready" -eq 1 ] || { echo "Garage failed to become ready" >&2; return 1; }

  start_awanfs_for_store "garage" "$AWANFS_PORT" "$awanfs_dir"

  cat > "$wdir/rclone.conf" <<EOF
[garage]
type = s3
provider = Other
access_key_id = ${GARAGE_ACCESS_KEY_ID}
secret_access_key = ${GARAGE_SECRET_ACCESS_KEY}
endpoint = ${GARAGE_ENDPOINT}
region = ${GARAGE_REGION}
force_path_style = true

[awanfs]
type = s3
provider = Other
access_key_id = ${AWANFS_ACCESS_KEY}
secret_access_key = ${AWANFS_SECRET_KEY}
endpoint = ${AWANFS_ENDPOINT}
region = us-east-1
force_path_style = true
EOF
  export RCLONE_CONFIG="$wdir/rclone.conf"

  seed_common_and_optional_fixtures "garage" "$GARAGE_ENDPOINT" "$GARAGE_ACCESS_KEY_ID" "$GARAGE_SECRET_ACCESS_KEY" "$GARAGE_REGION" "$SRC_BUCKET" "$wdir" 0 0 1 0
  run_extracted_block "garage" "$DEFAULT_DOC" "$wdir/exec"
  compare_store_migration "garage" "$GARAGE_ENDPOINT" "$GARAGE_ACCESS_KEY_ID" "$GARAGE_SECRET_ACCESS_KEY" "$GARAGE_REGION" "$AWANFS_ENDPOINT" "$SRC_BUCKET" "$DST_BUCKET" "$wdir" 0 0 1 0

  stop_child "$ACTIVE_SRC_PID"
  stop_child "$ACTIVE_AWANFS_PID"
  ACTIVE_SRC_PID=""
  ACTIVE_AWANFS_PID=""
  ACTIVE_STORE=""
}

run_seaweedfs_migration() {
  ACTIVE_STORE="seaweedfs"
  echo "=== [2/3] Verifying SeaweedFS (${SEAWEEDFS_RELEASE}) -> AwanFS ==="
  local wdir="$BASE_DIR/seaweedfs"
  local data_dir="$wdir/data"
  local awanfs_dir="$wdir/awanfs-data"
  mkdir -p "$data_dir" "$wdir/exec"

  read -r S3_P S3_G M_P M_G V_P V_G F_P F_G A_P A_G AWANFS_PORT <<<"$(free_ports 11)"
  export SEAWEEDFS_ENDPOINT="http://127.0.0.1:${S3_P}"
  export SEAWEEDFS_REGION="us-east-1"
  export SEAWEEDFS_ACCESS_KEY_ID="seaweedadmin"
  export SEAWEEDFS_SECRET_ACCESS_KEY="seaweedadminsecret"
  export AWANFS_ENDPOINT="http://127.0.0.1:${AWANFS_PORT}"
  export SRC_BUCKET="mig-seaweed-src"
  export DST_BUCKET="mig-seaweed-src"
  export WORK_DIR="$wdir"

  AWS_ACCESS_KEY_ID="$SEAWEEDFS_ACCESS_KEY_ID" \
  AWS_SECRET_ACCESS_KEY="$SEAWEEDFS_SECRET_ACCESS_KEY" \
  AWS_DEFAULT_REGION="$SEAWEEDFS_REGION" \
  S3_BUCKET="$SRC_BUCKET" \
    "$SEAWEEDFS_BIN" mini \
    -dir "$data_dir" \
    -ip 127.0.0.1 \
    -ip.bind 127.0.0.1 \
    -master.port "$M_P" -master.port.grpc "$M_G" \
    -volume.port "$V_P" -volume.port.grpc "$V_G" \
    -filer.port "$F_P" -filer.port.grpc "$F_G" \
    -s3.port "$S3_P" -s3.port.grpc "$S3_G" \
    -s3.port.iceberg 0 -s3.port.lance 0 \
    -admin.port "$A_P" -admin.port.grpc "$A_G" -admin.port.legacy 0 \
    -webdav=false \
    -admin.ui=false \
    -master.telemetry=false \
    -bucket "$SRC_BUCKET" \
    >"$LOG_DIR/seaweedfs.log" 2>&1 &
  ACTIVE_SRC_PID=$!

  local ready=0
  for _ in $(seq 1 150); do
    if AWS_ACCESS_KEY_ID="$SEAWEEDFS_ACCESS_KEY_ID" \
       AWS_SECRET_ACCESS_KEY="$SEAWEEDFS_SECRET_ACCESS_KEY" \
       AWS_DEFAULT_REGION="$SEAWEEDFS_REGION" \
       aws --endpoint-url "$SEAWEEDFS_ENDPOINT" s3api list-objects-v2 --bucket "$SRC_BUCKET" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.2
  done
  [ "$ready" -eq 1 ] || { echo "SeaweedFS failed to become ready" >&2; return 1; }

  start_awanfs_for_store "seaweedfs" "$AWANFS_PORT" "$awanfs_dir"

  cat > "$wdir/rclone.conf" <<EOF
[seaweedfs]
type = s3
provider = Other
access_key_id = ${SEAWEEDFS_ACCESS_KEY_ID}
secret_access_key = ${SEAWEEDFS_SECRET_ACCESS_KEY}
endpoint = ${SEAWEEDFS_ENDPOINT}
region = ${SEAWEEDFS_REGION}
force_path_style = true

[awanfs]
type = s3
provider = Other
access_key_id = ${AWANFS_ACCESS_KEY}
secret_access_key = ${AWANFS_SECRET_KEY}
endpoint = ${AWANFS_ENDPOINT}
region = us-east-1
force_path_style = true
EOF
  export RCLONE_CONFIG="$wdir/rclone.conf"

  seed_common_and_optional_fixtures "seaweedfs" "$SEAWEEDFS_ENDPOINT" "$SEAWEEDFS_ACCESS_KEY_ID" "$SEAWEEDFS_SECRET_ACCESS_KEY" "$SEAWEEDFS_REGION" "$SRC_BUCKET" "$wdir" 1 1 1 1
  run_extracted_block "seaweedfs" "$DEFAULT_DOC" "$wdir/exec"
  compare_store_migration "seaweedfs" "$SEAWEEDFS_ENDPOINT" "$SEAWEEDFS_ACCESS_KEY_ID" "$SEAWEEDFS_SECRET_ACCESS_KEY" "$SEAWEEDFS_REGION" "$AWANFS_ENDPOINT" "$SRC_BUCKET" "$DST_BUCKET" "$wdir" 1 1 1 1

  stop_child "$ACTIVE_SRC_PID"
  stop_child "$ACTIVE_AWANFS_PID"
  ACTIVE_SRC_PID=""
  ACTIVE_AWANFS_PID=""
  ACTIVE_STORE=""
}

run_rustfs_migration() {
  ACTIVE_STORE="rustfs"
  echo "=== [3/3] Verifying RustFS (${RUSTFS_RELEASE}) -> AwanFS ==="
  local wdir="$BASE_DIR/rustfs"
  local data_dir="$wdir/data"
  local awanfs_dir="$wdir/awanfs-data"
  mkdir -p "$data_dir" "$wdir/exec"

  read -r RUSTFS_PORT AWANFS_PORT <<<"$(free_ports 2)"
  export RUSTFS_ENDPOINT="http://127.0.0.1:${RUSTFS_PORT}"
  export RUSTFS_REGION="us-east-1"
  export RUSTFS_ACCESS_KEY_ID="rustfsadmin"
  export RUSTFS_SECRET_ACCESS_KEY="rustfsadminsecret"
  export AWANFS_ENDPOINT="http://127.0.0.1:${AWANFS_PORT}"
  export SRC_BUCKET="mig-rustfs-src"
  export DST_BUCKET="mig-rustfs-src"
  export WORK_DIR="$wdir"

  RUSTFS_ACCESS_KEY="$RUSTFS_ACCESS_KEY_ID" \
  RUSTFS_SECRET_KEY="$RUSTFS_SECRET_ACCESS_KEY" \
    "$RUSTFS_BIN" server \
    --address "127.0.0.1:${RUSTFS_PORT}" \
    --access-key "$RUSTFS_ACCESS_KEY_ID" \
    --secret-key "$RUSTFS_SECRET_ACCESS_KEY" \
    "$data_dir" \
    >"$LOG_DIR/rustfs.log" 2>&1 &
  ACTIVE_SRC_PID=$!

  local ready=0
  for _ in $(seq 1 150); do
    if AWS_ACCESS_KEY_ID="$RUSTFS_ACCESS_KEY_ID" \
       AWS_SECRET_ACCESS_KEY="$RUSTFS_SECRET_ACCESS_KEY" \
       AWS_DEFAULT_REGION="$RUSTFS_REGION" \
       aws --endpoint-url "$RUSTFS_ENDPOINT" s3api list-buckets >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.2
  done
  [ "$ready" -eq 1 ] || { echo "RustFS failed to become ready" >&2; return 1; }

  AWS_ACCESS_KEY_ID="$RUSTFS_ACCESS_KEY_ID" \
  AWS_SECRET_ACCESS_KEY="$RUSTFS_SECRET_ACCESS_KEY" \
  AWS_DEFAULT_REGION="$RUSTFS_REGION" \
    aws --endpoint-url "$RUSTFS_ENDPOINT" s3api create-bucket --bucket "$SRC_BUCKET" >/dev/null

  start_awanfs_for_store "rustfs" "$AWANFS_PORT" "$awanfs_dir"

  cat > "$wdir/rclone.conf" <<EOF
[rustfs]
type = s3
provider = Other
access_key_id = ${RUSTFS_ACCESS_KEY_ID}
secret_access_key = ${RUSTFS_SECRET_ACCESS_KEY}
endpoint = ${RUSTFS_ENDPOINT}
region = ${RUSTFS_REGION}
force_path_style = true

[awanfs]
type = s3
provider = Other
access_key_id = ${AWANFS_ACCESS_KEY}
secret_access_key = ${AWANFS_SECRET_KEY}
endpoint = ${AWANFS_ENDPOINT}
region = us-east-1
force_path_style = true
EOF
  export RCLONE_CONFIG="$wdir/rclone.conf"

  seed_common_and_optional_fixtures "rustfs" "$RUSTFS_ENDPOINT" "$RUSTFS_ACCESS_KEY_ID" "$RUSTFS_SECRET_ACCESS_KEY" "$RUSTFS_REGION" "$SRC_BUCKET" "$wdir" 1 1 1 1
  run_extracted_block "rustfs" "$DEFAULT_DOC" "$wdir/exec"
  compare_store_migration "rustfs" "$RUSTFS_ENDPOINT" "$RUSTFS_ACCESS_KEY_ID" "$RUSTFS_SECRET_ACCESS_KEY" "$RUSTFS_REGION" "$AWANFS_ENDPOINT" "$SRC_BUCKET" "$DST_BUCKET" "$wdir" 1 1 1 1

  stop_child "$ACTIVE_SRC_PID"
  stop_child "$ACTIVE_AWANFS_PID"
  ACTIVE_SRC_PID=""
  ACTIVE_AWANFS_PID=""
  ACTIVE_STORE=""
}

run_garage_migration
run_seaweedfs_migration
run_rustfs_migration

FAILED=0
echo "=== Garage, SeaweedFS, and RustFS -> AwanFS migration verification PASSED ==="
