"""s3cmd client compatibility harness (#670)."""

import sys
import tempfile
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CLIENT = "s3cmd"


def main() -> int:
    cfg = common.env_config()
    bucket = cfg["bucket"]
    parsed = urlparse(cfg["endpoint"])
    host = parsed.netloc

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        conf_path = tmp_path / ".s3cfg"
        conf_path.write_text(
            "[default]\n"
            f"access_key = {cfg['access_key']}\n"
            f"secret_key = {cfg['secret_key']}\n"
            f"host_base = {host}\n"
            f"host_bucket = {host}\n"
            f"bucket_location = {cfg['region']}\n"
            "use_https = False\n"
            "signature_v2 = False\n"
            "check_ssl_certificate = False\n",
            encoding="utf-8",
        )

        ver_proc = common.run_cmd(["s3cmd", "--version"], check=False)
        version = (ver_proc.stdout or ver_proc.stderr or "unknown").strip().splitlines()[0]

        def sc(*args: str, check: bool = True):
            return common.run_cmd(["s3cmd", "-c", str(conf_path), *args], check=check)

        single_file = tmp_path / "single.txt"
        single_file.write_bytes(common.SINGLE_PAYLOAD)
        mp_file = tmp_path / "mp.bin"
        mp_file.write_bytes(b"D" * common.MULTIPART_SIZE)
        range_file = tmp_path / "range.txt"
        range_file.write_bytes(common.RANGE_PAYLOAD)

        def create_bucket() -> None:
            sc("mb", f"s3://{bucket}")

        def put_single() -> None:
            sc("put", str(single_file), f"s3://{bucket}/single.txt")
            out = tmp_path / "single.out"
            sc("get", "--force", f"s3://{bucket}/single.txt", str(out))
            if out.read_bytes() != common.SINGLE_PAYLOAD:
                raise RuntimeError("single.txt content mismatch")

        def put_multipart_20mib() -> None:
            sc("put", "--multipart-chunk-size-mb=5", str(mp_file), f"s3://{bucket}/multipart.bin")
            info = sc("info", f"s3://{bucket}/multipart.bin").stdout
            if str(common.MULTIPART_SIZE) not in info:
                raise RuntimeError(f"unexpected multipart info: {info}")

        def get_range() -> None:
            sc("put", str(range_file), f"s3://{bucket}/range.txt")
            out = tmp_path / "range.out"
            out.write_bytes(common.RANGE_PAYLOAD[:26])
            sc("get", "--continue", f"s3://{bucket}/range.txt", str(out))
            data = out.read_bytes()
            if data != common.RANGE_PAYLOAD:
                raise RuntimeError(f"s3cmd --continue range download returned {len(data)} bytes instead of {len(common.RANGE_PAYLOAD)}")

        def head() -> None:
            info = sc("info", f"s3://{bucket}/range.txt").stdout
            if f"File size: {len(common.RANGE_PAYLOAD)}" not in info:
                raise RuntimeError(f"unexpected info output: {info}")

        def list_v2_prefix_delim() -> None:
            for k in ("dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"):
                sc("put", str(single_file), f"s3://{bucket}/{k}")
            listing = sc("ls", f"s3://{bucket}/dir/").stdout
            if f"s3://{bucket}/dir/a/" not in listing or f"s3://{bucket}/dir/b/" not in listing or f"s3://{bucket}/dir/top.txt" not in listing:
                raise RuntimeError(f"unexpected listing: {listing}")

        def copy() -> None:
            sc("cp", "--acl-private", f"s3://{bucket}/single.txt", f"s3://{bucket}/copied.txt")
            out = tmp_path / "copied.out"
            sc("get", "--force", f"s3://{bucket}/copied.txt", str(out))
            if out.read_bytes() != common.SINGLE_PAYLOAD:
                raise RuntimeError("copied content mismatch")

        def tagging() -> None:
            sc("settagging", f"s3://{bucket}/single.txt", "a=1&b=2")
            got = sc("gettagging", f"s3://{bucket}/single.txt").stdout
            if "a" not in got or "b" not in got:
                raise RuntimeError(f"unexpected gettagging output: {got}")
            sc("deltagging", f"s3://{bucket}/single.txt")

        def presigned_get() -> None:
            url = sc("signurl", f"s3://{bucket}/single.txt", "+300").stdout.strip().splitlines()[-1].strip()
            common.fetch_presigned_get(url)

        def versioned_delete() -> None:
            ver_bkt = f"{bucket}-ver"
            sc("mb", f"s3://{ver_bkt}")
            sc("setversioning", f"s3://{ver_bkt}", "enable")
            v1_f = tmp_path / "v1.txt"
            v2_f = tmp_path / "v2.txt"
            v1_f.write_bytes(b"v1")
            v2_f.write_bytes(b"v2")
            sc("put", str(v1_f), f"s3://{ver_bkt}/ver.txt")
            sc("put", str(v2_f), f"s3://{ver_bkt}/ver.txt")
            sc("del", f"s3://{ver_bkt}/ver.txt")
            proc = sc("get", "--force", f"s3://{ver_bkt}/ver.txt", str(tmp_path / "gone.out"), check=False)
            if proc.returncode == 0:
                raise RuntimeError("s3cmd get after delete marker unexpectedly succeeded")

        def delete_bucket() -> None:
            sc("del", "--recursive", "--force", f"s3://{bucket}")
            sc("rb", f"s3://{bucket}")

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
