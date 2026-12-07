"""aws CLI client compatibility harness (#670)."""

import json
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CLIENT = "aws-cli"


def main() -> int:
    cfg = common.env_config()
    endpoint = cfg["endpoint"]
    bucket = cfg["bucket"]

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        conf_path = tmp_path / "aws_config"
        conf_path.write_text(
            "[default]\n"
            "s3 =\n"
            "  addressing_style = path\n"
            "  multipart_threshold = 8MB\n"
            "  multipart_chunksize = 5MB\n",
            encoding="utf-8",
        )
        env = os.environ.copy()
        env["AWS_ACCESS_KEY_ID"] = cfg["access_key"]
        env["AWS_SECRET_ACCESS_KEY"] = cfg["secret_key"]
        env["AWS_DEFAULT_REGION"] = cfg["region"]
        env["AWS_EC2_METADATA_DISABLED"] = "true"
        env["AWS_CONFIG_FILE"] = str(conf_path)
        env["AWS_PAGER"] = ""

        ver_proc = common.run_cmd(["aws", "--version"], env=env, check=False)
        version = (ver_proc.stdout or ver_proc.stderr or "unknown").strip().splitlines()[0]

        def aws_s3api(*args: str) -> str:
            return common.run_cmd(["aws", "--endpoint-url", endpoint, "s3api", *args], env=env).stdout

        single_file = tmp_path / "single.txt"
        single_file.write_bytes(common.SINGLE_PAYLOAD)
        mp_file = tmp_path / "mp.bin"
        mp_file.write_bytes(b"A" * common.MULTIPART_SIZE)
        range_file = tmp_path / "range.txt"
        range_file.write_bytes(common.RANGE_PAYLOAD)

        def create_bucket() -> None:
            aws_s3api("create-bucket", "--bucket", bucket)

        def put_single() -> None:
            aws_s3api("put-object", "--bucket", bucket, "--key", "single.txt", "--body", str(single_file))
            out = tmp_path / "single.out"
            aws_s3api("get-object", "--bucket", bucket, "--key", "single.txt", str(out))
            if out.read_bytes() != common.SINGLE_PAYLOAD:
                raise RuntimeError("single.txt content mismatch")

        def put_multipart_20mib() -> None:
            common.run_cmd(["aws", "--endpoint-url", endpoint, "s3", "cp", str(mp_file), f"s3://{bucket}/multipart.bin"], env=env)
            head_out = json.loads(aws_s3api("head-object", "--bucket", bucket, "--key", "multipart.bin"))
            if head_out.get("ContentLength") != common.MULTIPART_SIZE:
                raise RuntimeError(f"unexpected ContentLength: {head_out.get('ContentLength')}")

        def get_range() -> None:
            aws_s3api("put-object", "--bucket", bucket, "--key", "range.txt", "--body", str(range_file))
            out = tmp_path / "range.out"
            aws_s3api("get-object", "--bucket", bucket, "--key", "range.txt", "--range", common.RANGE_SLICE_HEADER, str(out))
            if out.read_bytes() != common.RANGE_EXPECTED:
                raise RuntimeError(f"range mismatch: {out.read_bytes()!r}")

        def head() -> None:
            head_out = json.loads(aws_s3api("head-object", "--bucket", bucket, "--key", "range.txt"))
            if head_out.get("ContentLength") != len(common.RANGE_PAYLOAD):
                raise RuntimeError(f"head ContentLength mismatch: {head_out}")

        def list_v2_prefix_delim() -> None:
            for k in ("dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"):
                aws_s3api("put-object", "--bucket", bucket, "--key", k, "--body", str(single_file))
            resp = json.loads(aws_s3api("list-objects-v2", "--bucket", bucket, "--prefix", "dir/", "--delimiter", "/"))
            prefixes = sorted(p["Prefix"] for p in resp.get("CommonPrefixes", []))
            keys = [o["Key"] for o in resp.get("Contents", [])]
            if prefixes != ["dir/a/", "dir/b/"] or keys != ["dir/top.txt"]:
                raise RuntimeError(f"unexpected list-objects-v2: prefixes={prefixes}, keys={keys}")

        def copy() -> None:
            aws_s3api("copy-object", "--bucket", bucket, "--key", "copied.txt", "--copy-source", f"{bucket}/single.txt")
            out = tmp_path / "copied.out"
            aws_s3api("get-object", "--bucket", bucket, "--key", "copied.txt", str(out))
            if out.read_bytes() != common.SINGLE_PAYLOAD:
                raise RuntimeError("copied content mismatch")

        def tagging() -> None:
            aws_s3api("put-object-tagging", "--bucket", bucket, "--key", "single.txt",
                      "--tagging", "TagSet=[{Key=a,Value=1},{Key=b,Value=2}]")
            got = json.loads(aws_s3api("get-object-tagging", "--bucket", bucket, "--key", "single.txt"))
            tags = {t["Key"]: t["Value"] for t in got.get("TagSet", [])}
            if tags != {"a": "1", "b": "2"}:
                raise RuntimeError(f"unexpected tags: {tags}")
            aws_s3api("delete-object-tagging", "--bucket", bucket, "--key", "single.txt")

        def presigned_get() -> None:
            url = common.run_cmd(
                ["aws", "--endpoint-url", endpoint, "s3", "presign", f"s3://{bucket}/single.txt", "--expires-in", "300"],
                env=env,
            ).stdout.strip()
            common.fetch_presigned_get(url)

        def versioned_delete() -> None:
            aws_s3api("put-bucket-versioning", "--bucket", bucket, "--versioning-configuration", "Status=Enabled")
            v1_f = tmp_path / "v1.txt"
            v2_f = tmp_path / "v2.txt"
            v1_f.write_bytes(b"v1")
            v2_f.write_bytes(b"v2")
            v1 = json.loads(aws_s3api("put-object", "--bucket", bucket, "--key", "ver.txt", "--body", str(v1_f)))["VersionId"]
            v2 = json.loads(aws_s3api("put-object", "--bucket", bucket, "--key", "ver.txt", "--body", str(v2_f)))["VersionId"]
            del_res = json.loads(aws_s3api("delete-object", "--bucket", bucket, "--key", "ver.txt"))
            if not del_res.get("DeleteMarker"):
                raise RuntimeError(f"expected DeleteMarker, got {del_res}")
            proc = common.run_cmd(["aws", "--endpoint-url", endpoint, "s3api", "get-object", "--bucket", bucket, "--key", "ver.txt", str(tmp_path / "gone.out")], env=env, check=False)
            if proc.returncode == 0:
                raise RuntimeError("plain GET after delete marker unexpectedly succeeded")
            v2_out = tmp_path / "v2.out"
            aws_s3api("get-object", "--bucket", bucket, "--key", "ver.txt", "--version-id", v2, str(v2_out))
            if v2_out.read_bytes() != b"v2":
                raise RuntimeError("versioned GET v2 mismatch")
            aws_s3api("delete-object", "--bucket", bucket, "--key", "ver.txt", "--version-id", v1)

        def delete_bucket() -> None:
            versions = json.loads(aws_s3api("list-object-versions", "--bucket", bucket))
            for item in versions.get("Versions", []) + versions.get("DeleteMarkers", []):
                aws_s3api("delete-object", "--bucket", bucket, "--key", item["Key"], "--version-id", item["VersionId"])
            aws_s3api("delete-bucket", "--bucket", bucket)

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
