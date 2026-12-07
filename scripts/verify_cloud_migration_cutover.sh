#!/usr/bin/env bash
# Verifies zero-downtime two-phase cloud S3 -> AwanFS cutover using the verbatim
# commands in docs/migrate-from-cloud-s3.md (#733).
# Modes:
#   bash scripts/verify_cloud_migration_cutover.sh
#       Run full end-to-end verification against a self-contained local S3 endpoint and AwanFS
#   bash scripts/verify_cloud_migration_cutover.sh --extract PHASE [DOC]
#       Print JSON array of commands in cutover-<PHASE> (phase1, phase2, verify)
#   bash scripts/verify_cloud_migration_cutover.sh --check-executed PHASE DOC EXECUTED_JSON
#       Assert every cutover-<PHASE> command is in EXECUTED_JSON
#   bash scripts/verify_cloud_migration_cutover.sh --run-block PHASE [DOC]
#       Run extracted cutover-<PHASE> commands and check coverage
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEFAULT_DOC="$ROOT/docs/migrate-from-cloud-s3.md"
RCLONE_RELEASE="${RCLONE_RELEASE:-v1.69.1}"

validate_phase() {
  case "${1:-}" in
    phase1|phase2|verify) return 0 ;;
    *)
      echo "unknown phase '${1:-}' (expected: phase1, phase2, verify)" >&2
      return 2
      ;;
  esac
}

extract_commands() {
  local phase="$1"
  local doc="$2"
  validate_phase "$phase"
  python3 - "$phase" "$doc" <<'PY'
import json
import sys

phase, doc_path = sys.argv[1], sys.argv[2]
START = f"<!-- awanfs:cutover-{phase}:start -->"
END = f"<!-- awanfs:cutover-{phase}:end -->"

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
    print(f"missing cutover-{phase} markers ({START} .. {END}) in {doc_path}", file=sys.stderr)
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
    print(f"unclosed code fence inside cutover-{phase} in {doc_path}", file=sys.stderr)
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
    print(f"no commands found inside cutover-{phase} in {doc_path}", file=sys.stderr)
    sys.exit(1)

print(json.dumps(commands))
PY
}

check_executed() {
  local phase="$1"
  local doc="$2"
  local executed_json="$3"
  validate_phase "$phase"
  python3 - "$phase" "$doc" "$executed_json" "$(extract_commands "$phase" "$doc")" <<'PY'
import json
import sys

phase, doc_path, exec_path, expected_raw = sys.argv[1:5]
expected = json.loads(expected_raw)
with open(exec_path, encoding="utf-8") as fh:
    executed = json.load(fh)

if not isinstance(executed, list):
    print(f"executed log {exec_path} is not a JSON list", file=sys.stderr)
    sys.exit(1)

missing = [cmd for i, cmd in enumerate(expected) if i >= len(executed) or executed[i] != cmd]
if missing or len(executed) != len(expected):
    print(
        f"FAIL: not every cutover-{phase} command from {doc_path} was executed "
        f"(executed {len(executed)}/{len(expected)})",
        file=sys.stderr,
    )
    for m in missing:
        print(f"  unexecuted or mismatched command: {m}", file=sys.stderr)
    sys.exit(1)

print(f"ok    {phase}: block coverage: {len(executed)}/{len(expected)} commands executed verbatim")
PY
}

run_extracted_block() {
  local phase="$1"
  local doc="$2"
  local work_tmp="${3:-}"
  validate_phase "$phase"
  local own_tmp=0
  if [ -z "$work_tmp" ]; then
    work_tmp="$(mktemp -d "${RUNNER_TEMP:-/tmp}/awanfs-cutover-block.XXXXXX")"
    own_tmp=1
  else
    mkdir -p "$work_tmp"
  fi
  local extracted_json="$work_tmp/extracted_${phase}.json"
  local executed_json="$work_tmp/executed_${phase}.json"
  extract_commands "$phase" "$doc" > "$extracted_json"
  printf '[]\n' > "$executed_json"

  local count
  count=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))))' "$extracted_json")
  local i=0
  local rc=0
  while [ "$i" -lt "$count" ]; do
    local cmd
    cmd=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[int(sys.argv[2])])' "$extracted_json" "$i")
    echo "[cutover-${phase} $((i + 1))/$count] $cmd"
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
      echo "FAIL  cutover-${phase} command $((i + 1)) exited $rc: $cmd" >&2
      break
    fi
    i=$((i + 1))
  done

  if ! check_executed "$phase" "$doc" "$executed_json"; then
    rc=1
  fi
  if [ "$own_tmp" -eq 1 ]; then
    rm -rf "$work_tmp"
  fi
  return "$rc"
}

case "${1:-}" in
  --extract)
    [ $# -ge 2 ] || { echo "usage: $0 --extract PHASE [DOC]" >&2; exit 2; }
    extract_commands "$2" "${3:-$DEFAULT_DOC}"
    exit 0
    ;;
  --check-executed)
    [ $# -ge 4 ] || { echo "usage: $0 --check-executed PHASE DOC EXECUTED_JSON" >&2; exit 2; }
    check_executed "$2" "$3" "$4"
    exit 0
    ;;
  --run-block)
    [ $# -ge 2 ] || { echo "usage: $0 --run-block PHASE [DOC]" >&2; exit 2; }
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
  zip_tmp="$(mktemp -d "${RUNNER_TEMP:-/tmp}/rclone-dl.XXXXXX")"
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
RCLONE_BIN="$(fetch_rclone)"
export PATH="$(dirname "$RCLONE_BIN"):$PATH"

echo "awanfs: $("$AWANFS_BIN" --version 2>&1 || true)"
echo "rclone: $(rclone --version 2>&1 | head -n 1)"

BASE_DIR="$(mktemp -d "${RUNNER_TEMP:-/tmp}/awanfs-cloud-cutover.XXXXXX")"
LOG_DIR="$BASE_DIR/logs"
mkdir -p "$LOG_DIR" "$BASE_DIR/src-data" "$BASE_DIR/dst-data" "$BASE_DIR/exec"

SRC_PID=""
DST_PID=""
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
  stop_child "$SRC_PID"
  stop_child "$DST_PID"
  SRC_PID=""
  DST_PID=""
  if [ "$rc" -ne 0 ] || [ "$FAILED" -ne 0 ]; then
    echo "--- Source S3 endpoint log tail ---" >&2
    tail -n 40 "$LOG_DIR/src-s3.log" 2>/dev/null >&2 || true
    echo "--- Destination AwanFS log tail ---" >&2
    tail -n 40 "$LOG_DIR/dst-awanfs.log" 2>/dev/null >&2 || true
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

read -r SRC_PORT DST_PORT <<<"$(free_ports 2)"

export AWS_PAGER=""
export SRC_ENDPOINT="http://127.0.0.1:${SRC_PORT}"
export SRC_REGION="us-east-1"
export SRC_ACCESS_KEY_ID="cloudsrcadmin"
export SRC_SECRET_ACCESS_KEY="cloudsrcsecretkey"

export AWANFS_ENDPOINT="http://127.0.0.1:${DST_PORT}"
export AWS_ACCESS_KEY_ID="awanfsdstadmin"
export AWS_SECRET_ACCESS_KEY="awanfsdstsecretkey"
export AWS_DEFAULT_REGION="us-east-1"

export SRC_BUCKET="cloud-cutover-prod"
export DST_BUCKET="cloud-cutover-prod"
export WORK_DIR="$BASE_DIR"

python3 -c 'print("".join(f"{i:02x}" for i in range(32)))' > "$BASE_DIR/src-master.key"
python3 -c 'print("".join(f"{(255 - i):02x}" for i in range(32)))' > "$BASE_DIR/dst-master.key"
chmod 600 "$BASE_DIR/src-master.key" "$BASE_DIR/dst-master.key"

AWANFS_ACCESS_KEY="$SRC_ACCESS_KEY_ID" \
AWANFS_SECRET_KEY="$SRC_SECRET_ACCESS_KEY" \
  "$AWANFS_BIN" --port "$SRC_PORT" --data-dir "$BASE_DIR/src-data" --sse-master-key-file "$BASE_DIR/src-master.key" \
  >"$LOG_DIR/src-s3.log" 2>&1 &
SRC_PID=$!

AWANFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" \
AWANFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
  "$AWANFS_BIN" --port "$DST_PORT" --data-dir "$BASE_DIR/dst-data" --sse-master-key-file "$BASE_DIR/dst-master.key" \
  >"$LOG_DIR/dst-awanfs.log" 2>&1 &
DST_PID=$!

wait_ready() {
  local name="$1"
  local url="$2"
  local ready=0
  for _ in $(seq 1 120); do
    if curl -sf "${url}/_awanfs/health/ready" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.1
  done
  [ "$ready" -eq 1 ] || { echo "${name} failed to become ready at ${url}" >&2; return 1; }
}

wait_ready "Source local S3" "$SRC_ENDPOINT"
wait_ready "Destination AwanFS" "$AWANFS_ENDPOINT"

cat > "$BASE_DIR/rclone.conf" <<EOF
[cloud]
type = s3
provider = Other
access_key_id = ${SRC_ACCESS_KEY_ID}
secret_access_key = ${SRC_SECRET_ACCESS_KEY}
endpoint = ${SRC_ENDPOINT}
region = ${SRC_REGION}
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
export RCLONE_CONFIG="$BASE_DIR/rclone.conf"

src_s3() {
  AWS_ACCESS_KEY_ID="$SRC_ACCESS_KEY_ID" \
  AWS_SECRET_ACCESS_KEY="$SRC_SECRET_ACCESS_KEY" \
  AWS_DEFAULT_REGION="$SRC_REGION" \
    aws --endpoint-url "$SRC_ENDPOINT" s3api "$@"
}

echo "=== [1/5] Seeding initial cloud S3 fixture bucket (${SRC_BUCKET}) ==="
src_s3 create-bucket --bucket "$SRC_BUCKET" >/dev/null
src_s3 put-bucket-versioning --bucket "$SRC_BUCKET" --versioning-configuration Status=Enabled
src_s3 put-bucket-encryption --bucket "$SRC_BUCKET" \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'

printf 'initial plain object from cloud s3\n' > "$BASE_DIR/plain.txt"
src_s3 put-object --bucket "$SRC_BUCKET" --key initial/plain.txt --body "$BASE_DIR/plain.txt" >/dev/null

python3 - "$BASE_DIR/part1.bin" "$BASE_DIR/part2.bin" <<'PY'
import sys
p1 = (b"AWANFS-CLOUD-P1-" * ((10 * 1024 * 1024) // 16))
p2 = (b"AWANFS-CLOUD-P2-" * ((10 * 1024 * 1024) // 16))
assert len(p1) == 10 * 1024 * 1024 and len(p2) == 10 * 1024 * 1024
open(sys.argv[1], "wb").write(p1)
open(sys.argv[2], "wb").write(p2)
PY
mp_uid=$(src_s3 create-multipart-upload --bucket "$SRC_BUCKET" --key initial/big-multipart-20m.bin --query UploadId --output text)
mp_e1=$(src_s3 upload-part --bucket "$SRC_BUCKET" --key initial/big-multipart-20m.bin --part-number 1 --upload-id "$mp_uid" --body "$BASE_DIR/part1.bin" --query ETag --output text)
mp_e2=$(src_s3 upload-part --bucket "$SRC_BUCKET" --key initial/big-multipart-20m.bin --part-number 2 --upload-id "$mp_uid" --body "$BASE_DIR/part2.bin" --query ETag --output text)
src_s3 complete-multipart-upload --bucket "$SRC_BUCKET" --key initial/big-multipart-20m.bin --upload-id "$mp_uid" \
  --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$mp_e1},{\"PartNumber\":2,\"ETag\":$mp_e2}]}" >/dev/null

printf '{"phase":"initial","service":"awanfs"}\n' > "$BASE_DIR/initial-headers.json"
src_s3 put-object --bucket "$SRC_BUCKET" --key initial/headers.json --body "$BASE_DIR/initial-headers.json" \
  --content-type "application/json" --cache-control "max-age=3600, public" --metadata "author=iskandar,phase=initial" >/dev/null

printf '{"version":1,"state":"active"}\n' > "$BASE_DIR/config-v1.json"
src_s3 put-object --bucket "$SRC_BUCKET" --key mutable/config.json --body "$BASE_DIR/config-v1.json" \
  --content-type "application/json" --cache-control "max-age=60" --metadata "revision=1,env=prod" >/dev/null

printf 'obsolete object present before cutover\n' > "$BASE_DIR/obsolete.txt"
src_s3 put-object --bucket "$SRC_BUCKET" --key obsolete/to-delete.txt --body "$BASE_DIR/obsolete.txt" >/dev/null

printf 'version-1-superseded\n' > "$BASE_DIR/ver1.txt"
printf 'version-2-current\n' > "$BASE_DIR/ver2.txt"
src_s3 put-object --bucket "$SRC_BUCKET" --key ver/history.txt --body "$BASE_DIR/ver1.txt" >/dev/null
src_s3 put-object --bucket "$SRC_BUCKET" --key ver/history.txt --body "$BASE_DIR/ver2.txt" >/dev/null

printf 'deleted-before-phase1\n' > "$BASE_DIR/pre-del.txt"
src_s3 put-object --bucket "$SRC_BUCKET" --key ver/pre-deleted.txt --body "$BASE_DIR/pre-del.txt" >/dev/null
src_s3 delete-object --bucket "$SRC_BUCKET" --key ver/pre-deleted.txt >/dev/null

src_s3 put-bucket-policy --bucket "$SRC_BUCKET" \
  --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"AllowPublicReadPrefix\",\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::${SRC_BUCKET}/public/*\"}]}"

src_s3 put-bucket-lifecycle-configuration --bucket "$SRC_BUCKET" \
  --lifecycle-configuration '{"Rules":[{"ID":"expire-tmp","Filter":{"Prefix":"tmp/"},"Status":"Enabled","Expiration":{"Days":30}}]}'

echo "=== [2/5] Running Phase 1 bulk sync verbatim from docs/migrate-from-cloud-s3.md ==="
run_extracted_block "phase1" "$DEFAULT_DOC" "$BASE_DIR/exec"

# Confirm Phase 1 synced all 6 initial live objects
phase1_count=$(aws --endpoint-url "$AWANFS_ENDPOINT" s3api list-objects-v2 --bucket "$DST_BUCKET" --query 'length(Contents)' --output text)
[ "$phase1_count" = "6" ] || { echo "FAIL: expected 6 objects after Phase 1, got $phase1_count" >&2; exit 1; }
echo "ok    phase1 initial sync: ${phase1_count}/6 initial live objects synced while source remains active"

echo "=== [3/5] Applying mid-migration mutations on source S3 (creates, overwrite, delete) ==="
printf 'new object created during active phase-1 writes\n' > "$BASE_DIR/mid-created.txt"
src_s3 put-object --bucket "$SRC_BUCKET" --key mid/created.txt --body "$BASE_DIR/mid-created.txt" >/dev/null

printf '{"phase":"mid-migration","new":true}\n' > "$BASE_DIR/mid-meta.json"
src_s3 put-object --bucket "$SRC_BUCKET" --key mid/created-meta.json --body "$BASE_DIR/mid-meta.json" \
  --content-type "application/json" --cache-control "no-cache" --metadata "author=iskandar,phase=mid" >/dev/null

printf '{"version":2,"state":"cutover-ready","extra":"updated-payload"}\n' > "$BASE_DIR/config-v2.json"
src_s3 put-object --bucket "$SRC_BUCKET" --key mutable/config.json --body "$BASE_DIR/config-v2.json" \
  --content-type "application/json" --cache-control "max-age=300, must-revalidate" --metadata "revision=2,env=prod" >/dev/null

src_s3 delete-object --bucket "$SRC_BUCKET" --key obsolete/to-delete.txt >/dev/null
echo "ok    mid-migration mutations applied: +2 created, 1 overwritten, 1 deleted on source"

echo "=== [4/5] Freezing source writes & running Phase 2 delta sync + Phase 3 verify verbatim ==="
run_extracted_block "phase2" "$DEFAULT_DOC" "$BASE_DIR/exec"
run_extracted_block "verify" "$DEFAULT_DOC" "$BASE_DIR/exec"

echo "=== [5/5] Deep parity verification (keys, deletes, bytes, ETags, metadata, SSE-S3, policy, lifecycle) ==="
python3 - "$SRC_ENDPOINT" "$SRC_ACCESS_KEY_ID" "$SRC_SECRET_ACCESS_KEY" "$SRC_REGION" "$AWANFS_ENDPOINT" "$SRC_BUCKET" "$DST_BUCKET" "$BASE_DIR" <<'PY'
import hashlib
import json
import os
import subprocess
import sys

src_ep, src_ak, src_sk, src_region, dst_ep, src_bkt, dst_bkt, work_dir = sys.argv[1:9]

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


expected_live = sorted([
    "initial/big-multipart-20m.bin",
    "initial/headers.json",
    "initial/plain.txt",
    "mid/created-meta.json",
    "mid/created.txt",
    "mutable/config.json",
    "ver/history.txt",
])
expected_created = ["mid/created-meta.json", "mid/created.txt"]
expected_overwritten = ["mutable/config.json"]
expected_deleted = ["obsolete/to-delete.txt"]

src_keys = sorted(o["Key"] for o in s3_json(src_ep, src_env, "list-objects-v2", "--bucket", src_bkt).get("Contents", []))
dst_keys = sorted(o["Key"] for o in s3_json(dst_ep, dst_env, "list-objects-v2", "--bucket", dst_bkt).get("Contents", []))

assert src_keys == expected_live, f"unexpected source live keys: {src_keys}"
assert dst_keys == expected_live, f"destination live key mismatch: src={src_keys} dst={dst_keys}"

for del_key in expected_deleted:
    assert del_key not in dst_keys, f"deleted key {del_key} still present in destination listing"
    res = subprocess.run(
        ["aws", "--endpoint-url", dst_ep, "s3api", "head-object", "--bucket", dst_bkt, "--key", del_key],
        env=dst_env,
        capture_output=True,
        text=True,
    )
    assert res.returncode != 0, f"deleted key {del_key} still accessible via head-object on destination"

print(f"ok    final live objects: {len(dst_keys)}/{len(expected_live)} keys match ({', '.join(dst_keys)})")
print(f"ok    mid-migration creates: {len(expected_created)}/{len(expected_created)} present on destination ({', '.join(expected_created)})")
print(f"ok    mid-migration deletes: {len(expected_deleted)}/{len(expected_deleted)} removed on destination ({', '.join(expected_deleted)})")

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
    assert bs == bd, f"byte mismatch on {key}: src={len(bs)} dst={len(bd)}"
    bytes_checked += 1

    src_head = s3_json(src_ep, src_env, "head-object", "--bucket", src_bkt, "--key", key)
    dst_head = s3_json(dst_ep, dst_env, "head-object", "--bucket", dst_bkt, "--key", key)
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

    if key == "mutable/config.json":
        assert b'"version":2' in bd and b'"cutover-ready"' in bd, f"stale overwrite body on {key}: {bd!r}"

print(f"ok    mid-migration overwrites: {len(expected_overwritten)}/{len(expected_overwritten)} updated to latest content/ETag ({', '.join(expected_overwritten)})")
print(f"ok    object bytes: {bytes_checked}/{len(src_keys)} byte-identical (multipart >=20MiB: {multipart_checked})")
print(f"ok    single-part ETags: {single_etag_checked}/{single_etag_checked} MD5 ETags match")

expected_meta = {
    "initial/headers.json": ("application/json", "max-age=3600, public", {"author": "iskandar", "phase": "initial"}),
    "mid/created-meta.json": ("application/json", "no-cache", {"author": "iskandar", "phase": "mid"}),
    "mutable/config.json": ("application/json", "max-age=300, must-revalidate", {"revision": "2", "env": "prod"}),
}
meta_checked = 0
for key, (want_ct, want_cc, want_user) in expected_meta.items():
    src_mh = s3_json(src_ep, src_env, "head-object", "--bucket", src_bkt, "--key", key)
    dst_mh = s3_json(dst_ep, dst_env, "head-object", "--bucket", dst_bkt, "--key", key)
    assert dst_mh.get("ContentType") == src_mh.get("ContentType") == want_ct, (
        f"Content-Type mismatch on {key}: src={src_mh.get('ContentType')!r} dst={dst_mh.get('ContentType')!r}"
    )
    assert dst_mh.get("CacheControl") == src_mh.get("CacheControl") == want_cc, (
        f"Cache-Control mismatch on {key}: src={src_mh.get('CacheControl')!r} dst={dst_mh.get('CacheControl')!r}"
    )
    dst_user = {k.lower(): v for k, v in dst_mh.get("Metadata", {}).items()}
    src_user = {k.lower(): v for k, v in src_mh.get("Metadata", {}).items()}
    assert src_user == want_user and all(dst_user.get(mk) == mv for mk, mv in src_user.items()), (
        f"user metadata mismatch on {key}: src={src_user} dst={dst_user} want={want_user}"
    )
    meta_checked += 1

print(f"ok    metadata & headers: {meta_checked}/{len(expected_meta)} objects match (Content-Type, Cache-Control, x-amz-meta-*)")

dst_sse_head = s3_json(dst_ep, dst_env, "head-object", "--bucket", dst_bkt, "--key", "initial/plain.txt")
assert dst_sse_head.get("ServerSideEncryption") == "AES256", f"missing AES256 on dst: {dst_sse_head}"
dst_bkt_enc = s3_json(dst_ep, dst_env, "get-bucket-encryption", "--bucket", dst_bkt)
rules = dst_bkt_enc.get("ServerSideEncryptionConfiguration", {}).get("Rules", [])
assert rules and rules[0]["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] == "AES256"
print("ok    SSE-S3 encryption: 1/1 default bucket policy (AES256) and object encryption verified")

src_pol = json.loads(s3_json(src_ep, src_env, "get-bucket-policy", "--bucket", src_bkt)["Policy"])
dst_pol = json.loads(s3_json(dst_ep, dst_env, "get-bucket-policy", "--bucket", dst_bkt)["Policy"])
assert src_pol == dst_pol, f"bucket policy mismatch: src={src_pol} dst={dst_pol}"
print(f"ok    bucket policy: {len(dst_pol.get('Statement', []))}/{len(src_pol.get('Statement', []))} statements match")

src_lc = s3_json(src_ep, src_env, "get-bucket-lifecycle-configuration", "--bucket", src_bkt).get("Rules", [])
dst_lc = s3_json(dst_ep, dst_env, "get-bucket-lifecycle-configuration", "--bucket", dst_bkt).get("Rules", [])
assert len(src_lc) == len(dst_lc) == 1
for field in ("ID", "Status", "Filter", "Expiration"):
    assert src_lc[0].get(field) == dst_lc[0].get(field)
print(f"ok    lifecycle rules: {len(dst_lc)}/{len(src_lc)} rules match (ID={dst_lc[0]['ID']!r})")
PY

FAILED=0
echo "=== Cloud S3 -> AwanFS two-phase cutover verification PASSED ==="
