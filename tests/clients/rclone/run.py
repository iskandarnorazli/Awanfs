"""rclone client compatibility harness (#670)."""

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CLIENT = "rclone"


def main() -> int:
    cfg = common.env_config()
    bucket = cfg["bucket"]

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        conf_path = tmp_path / "rclone.conf"
        conf_path.write_text(
            "[awanfs]\n"
            "type = s3\n"
            "provider = Other\n"
            "env_auth = false\n"
            f"access_key_id = {cfg['access_key']}\n"
            f"secret_access_key = {cfg['secret_key']}\n"
            f"region = {cfg['region']}\n"
            f"endpoint = {cfg['endpoint']}\n"
            "force_path_style = true\n",
            encoding="utf-8",
        )

        ver_proc = common.run_cmd(["rclone", "version"], check=False)
        version = (ver_proc.stdout or ver_proc.stderr or "unknown").strip().splitlines()[0]

        def rc(*args: str, check: bool = True):
            return common.run_cmd(["rclone", "--config", str(conf_path), *args], check=check)

        single_file = tmp_path / "single.txt"
        single_file.write_bytes(common.SINGLE_PAYLOAD)
        mp_file = tmp_path / "mp.bin"
        mp_file.write_bytes(b"C" * common.MULTIPART_SIZE)
        range_file = tmp_path / "range.txt"
        range_file.write_bytes(common.RANGE_PAYLOAD)

        def create_bucket() -> None:
            rc("mkdir", f"awanfs:{bucket}")

        def put_single() -> None:
            rc("copyto", str(single_file), f"awanfs:{bucket}/single.txt")
            got = rc("cat", f"awanfs:{bucket}/single.txt").stdout.encode("utf-8")
            if got != common.SINGLE_PAYLOAD:
                raise RuntimeError(f"single.txt mismatch: {got!r}")

        def put_multipart_20mib() -> None:
            rc("copyto", "--s3-upload-cutoff", "5M", "--s3-chunk-size", "5M", str(mp_file), f"awanfs:{bucket}/multipart.bin")
            info = json.loads(rc("size", "--json", f"awanfs:{bucket}/multipart.bin").stdout)
            if info.get("bytes") != common.MULTIPART_SIZE:
                raise RuntimeError(f"multipart size mismatch: {info}")

        def get_range() -> None:
            rc("copyto", str(range_file), f"awanfs:{bucket}/range.txt")
            got = rc("cat", "--offset", "10", "--count", "10", f"awanfs:{bucket}/range.txt").stdout.encode("utf-8")
            if got != common.RANGE_EXPECTED:
                raise RuntimeError(f"range mismatch: {got!r}")

        def head() -> None:
            stat = json.loads(rc("lsjson", "--stat", f"awanfs:{bucket}/range.txt").stdout)
            if stat.get("Size") != len(common.RANGE_PAYLOAD):
                raise RuntimeError(f"head size mismatch: {stat}")

        def list_v2_prefix_delim() -> None:
            for k in ("dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"):
                rc("copyto", str(single_file), f"awanfs:{bucket}/{k}")
            items = json.loads(rc("lsjson", "--s3-list-version", "2", f"awanfs:{bucket}/dir").stdout)
            dirs = sorted(i["Name"] for i in items if i.get("IsDir"))
            files = [i["Name"] for i in items if not i.get("IsDir")]
            if dirs != ["a", "b"] or files != ["top.txt"]:
                raise RuntimeError(f"unexpected lsjson: dirs={dirs}, files={files}")

        def copy() -> None:
            rc("copyto", f"awanfs:{bucket}/single.txt", f"awanfs:{bucket}/copied.txt")
            got = rc("cat", f"awanfs:{bucket}/copied.txt").stdout.encode("utf-8")
            if got != common.SINGLE_PAYLOAD:
                raise RuntimeError("copied content mismatch")

        def tagging() -> None:
            rc("copyto", "--header-upload", "X-Amz-Tagging: a=1&b=2", str(single_file), f"awanfs:{bucket}/tagged.txt")
            got = rc("cat", f"awanfs:{bucket}/tagged.txt").stdout.encode("utf-8")
            if got != common.SINGLE_PAYLOAD:
                raise RuntimeError("tagged object read mismatch")

        def presigned_get() -> None:
            url = rc("link", "--expire", "5m", f"awanfs:{bucket}/single.txt").stdout.strip()
            common.fetch_presigned_get(url)

        def versioned_delete() -> None:
            rc("backend", "versioning", f"awanfs:{bucket}", "Enabled")
            status = json.loads(rc("backend", "versioning", f"awanfs:{bucket}").stdout)
            if status != "Enabled":
                raise RuntimeError(f"expected versioning Enabled, got {status!r}")
            v1_f = tmp_path / "v1.txt"
            v2_f = tmp_path / "v2.txt"
            v1_f.write_bytes(b"v1")
            v2_f.write_bytes(b"v2")
            rc("copyto", str(v1_f), f"awanfs:{bucket}/ver.txt")
            rc("copyto", str(v2_f), f"awanfs:{bucket}/ver.txt")
            rc("deletefile", f"awanfs:{bucket}/ver.txt")
            proc = rc("copyto", "--error-on-no-transfer", f"awanfs:{bucket}/ver.txt", str(tmp_path / "gone.txt"), check=False)
            if proc.returncode == 0 or (tmp_path / "gone.txt").exists():
                raise RuntimeError("rclone copyto after delete marker unexpectedly succeeded")
            live = rc("lsf", f"awanfs:{bucket}").stdout.splitlines()
            if "ver.txt" in live:
                raise RuntimeError(f"ver.txt still present in live listing after delete marker: {live}")
            versions = json.loads(rc("lsjson", "--s3-versions", f"awanfs:{bucket}").stdout)
            ver_names = [v["Name"] for v in versions if v["Name"].startswith("ver")]
            if len(ver_names) < 2:
                raise RuntimeError(f"expected >=2 historical versions in --s3-versions listing, got {ver_names}")
            rc("backend", "cleanup-hidden", f"awanfs:{bucket}")

        def delete_bucket() -> None:
            rc("delete", f"awanfs:{bucket}")
            rc("backend", "cleanup-hidden", f"awanfs:{bucket}")
            rc("rmdir", f"awanfs:{bucket}")

        return common.run_tasks(CLIENT, version, {
            "create_bucket": create_bucket,
            "put_single": put_single,
            "put_multipart_20mib": put_multipart_20mib,
            "get_range": get_range,
            "head": head,
            "list_v2_prefix_delim": list_v2_prefix_delim,
            "copy": copy,
            "tagging": tagging,
            "presigned_get": presigned_get,
            "versioned_delete": versioned_delete,
            "delete_bucket": delete_bucket,
        })


if __name__ == "__main__":
    sys.exit(main())
