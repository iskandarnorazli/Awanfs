"""MinIO mc client compatibility harness (#670)."""

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CLIENT = "mc"


def main() -> int:
    cfg = common.env_config()
    bucket = cfg["bucket"]

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        cfg_dir = tmp_path / "mc-cfg"
        cfg_dir.mkdir(parents=True, exist_ok=True)

        ver_proc = common.run_cmd(["mc", "--version"], check=False)
        version = (ver_proc.stdout or ver_proc.stderr or "unknown").strip().splitlines()[0]

        def mc(*args: str, check: bool = True):
            return common.run_cmd(["mc", "--config-dir", str(cfg_dir), *args], check=check)

        mc("alias", "set", "awanfs", cfg["endpoint"], cfg["access_key"], cfg["secret_key"], "--api", "S3v4")

        single_file = tmp_path / "single.txt"
        single_file.write_bytes(common.SINGLE_PAYLOAD)
        mp_file = tmp_path / "mp.bin"
        mp_file.write_bytes(b"E" * common.MULTIPART_SIZE)
        range_file = tmp_path / "range.txt"
        range_file.write_bytes(common.RANGE_PAYLOAD)

        def create_bucket() -> None:
            mc("mb", f"awanfs/{bucket}")

        def put_single() -> None:
            mc("cp", str(single_file), f"awanfs/{bucket}/single.txt")
            got = mc("cat", f"awanfs/{bucket}/single.txt").stdout.encode("utf-8")
            if got != common.SINGLE_PAYLOAD:
                raise RuntimeError("single.txt content mismatch")

        def put_multipart_20mib() -> None:
            mc("cp", str(mp_file), f"awanfs/{bucket}/multipart.bin")
            stat = json.loads(mc("stat", "--json", f"awanfs/{bucket}/multipart.bin").stdout)
            if stat.get("size") != common.MULTIPART_SIZE:
                raise RuntimeError(f"unexpected size: {stat}")

        def get_range() -> None:
            mc("cp", str(range_file), f"awanfs/{bucket}/range.txt")
            got = mc("cat", "--offset", "10", "--count", "10", f"awanfs/{bucket}/range.txt").stdout.encode("utf-8")
            if got != common.RANGE_EXPECTED:
                raise RuntimeError(f"range mismatch: {got!r}")

        def head() -> None:
            stat = json.loads(mc("stat", "--json", f"awanfs/{bucket}/range.txt").stdout)
            if stat.get("size") != len(common.RANGE_PAYLOAD):
                raise RuntimeError(f"head size mismatch: {stat}")

        def list_v2_prefix_delim() -> None:
            for k in ("dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"):
                mc("cp", str(single_file), f"awanfs/{bucket}/{k}")
            raw = mc("ls", "--json", f"awanfs/{bucket}/dir/").stdout.strip().splitlines()
            items = [json.loads(line) for line in raw if line.strip()]
            keys = sorted(i.get("key") for i in items)
            if keys != ["a/", "b/", "top.txt"]:
                raise RuntimeError(f"unexpected mc ls keys: {keys}")

        def copy() -> None:
            mc("cp", f"awanfs/{bucket}/single.txt", f"awanfs/{bucket}/copied.txt")
            got = mc("cat", f"awanfs/{bucket}/copied.txt").stdout.encode("utf-8")
            if got != common.SINGLE_PAYLOAD:
                raise RuntimeError("copied content mismatch")

        def tagging() -> None:
            mc("tag", "set", f"awanfs/{bucket}/single.txt", "a=1&b=2")
            tag_out = json.loads(mc("tag", "list", "--json", f"awanfs/{bucket}/single.txt").stdout)
            tagset = tag_out.get("tagset", {})
            if tagset.get("a") != "1" or tagset.get("b") != "2":
                raise RuntimeError(f"unexpected tags: {tag_out}")
            mc("tag", "remove", f"awanfs/{bucket}/single.txt")

        def presigned_get() -> None:
            share = json.loads(mc("share", "download", "--json", "--expire", "1h", f"awanfs/{bucket}/single.txt").stdout)
            common.fetch_presigned_get(share["share"])

        def versioned_delete() -> None:
            mc("version", "enable", f"awanfs/{bucket}")
            v1_f = tmp_path / "v1.txt"
            v2_f = tmp_path / "v2.txt"
            v1_f.write_bytes(b"v1")
            v2_f.write_bytes(b"v2")
            mc("cp", str(v1_f), f"awanfs/{bucket}/ver.txt")
            mc("cp", str(v2_f), f"awanfs/{bucket}/ver.txt")
            mc("rm", f"awanfs/{bucket}/ver.txt")
            proc = mc("cat", f"awanfs/{bucket}/ver.txt", check=False)
            if proc.returncode == 0:
                raise RuntimeError("mc cat after delete marker unexpectedly succeeded")
            vers = [json.loads(l) for l in mc("ls", "--versions", "--json", f"awanfs/{bucket}/ver.txt").stdout.splitlines() if l.strip()]
            if not any(v.get("isDeleteMarker") for v in vers):
                raise RuntimeError(f"expected delete marker in versions: {vers}")
            mc("rm", "--versions", "--force", f"awanfs/{bucket}/ver.txt")

        def delete_bucket() -> None:
            mc("rm", "--recursive", "--versions", "--force", f"awanfs/{bucket}/")
            mc("rb", f"awanfs/{bucket}")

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
