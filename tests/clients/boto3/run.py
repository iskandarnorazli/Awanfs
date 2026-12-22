"""boto3 client compatibility harness (#670)."""

import sys
from pathlib import Path

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CLIENT = "boto3"


def main() -> int:
    cfg = common.env_config()
    bucket = cfg["bucket"]
    version = f"boto3/{boto3.__version__}"
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name=cfg["region"],
        config=Config(s3={"addressing_style": "path"}, signature_version="s3v4", retries={"max_attempts": 1}),
    )

    def create_bucket() -> None:
        s3.create_bucket(Bucket=bucket)

    def put_single() -> None:
        s3.put_object(Bucket=bucket, Key="single.txt", Body=common.SINGLE_PAYLOAD)
        body = s3.get_object(Bucket=bucket, Key="single.txt")["Body"].read()
        if body != common.SINGLE_PAYLOAD:
            raise RuntimeError("single.txt content mismatch")

    def put_multipart_20mib() -> None:
        part_size = 5 * 1024 * 1024
        part_bytes = b"B" * part_size
        upload_id = s3.create_multipart_upload(Bucket=bucket, Key="multipart.bin")["UploadId"]
        parts = []
        for idx in range(1, 5):
            resp = s3.upload_part(Bucket=bucket, Key="multipart.bin", PartNumber=idx, UploadId=upload_id, Body=part_bytes)
            parts.append({"PartNumber": idx, "ETag": resp["ETag"]})
        s3.complete_multipart_upload(Bucket=bucket, Key="multipart.bin", UploadId=upload_id, MultipartUpload={"Parts": parts})
        head_resp = s3.head_object(Bucket=bucket, Key="multipart.bin")
        if head_resp["ContentLength"] != common.MULTIPART_SIZE:
            raise RuntimeError(f"unexpected ContentLength: {head_resp['ContentLength']}")

    def get_range() -> None:
        import urllib.request

        etag = s3.put_object(Bucket=bucket, Key="range.txt", Body=common.RANGE_PAYLOAD)["ETag"]
        body = s3.get_object(Bucket=bucket, Key="range.txt", Range=common.RANGE_SLICE_HEADER, IfMatch=etag)["Body"].read()
        if body != common.RANGE_EXPECTED:
            raise RuntimeError(f"range mismatch: {body!r}")
        try:
            s3.get_object(Bucket=bucket, Key="range.txt", Range=common.RANGE_SLICE_HEADER, IfMatch='"00000000000000000000000000000000"')
            raise RuntimeError("stale IfMatch unexpectedly succeeded")
        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = exc.response.get("Error", {}).get("Code")
            if status != 412 or code != "PreconditionFailed":
                raise RuntimeError(f"expected 412 PreconditionFailed on stale IfMatch, got {status}/{code}") from exc
        pre_url = s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": "range.txt"}, ExpiresIn=300)
        req_match = urllib.request.Request(pre_url, headers={"Range": common.RANGE_SLICE_HEADER, "If-Range": etag})
        with urllib.request.urlopen(req_match, timeout=30) as resp:
            got = resp.read()
            if resp.status != 206 or got != common.RANGE_EXPECTED:
                raise RuntimeError(f"matching If-Range expected 206 + range slice, got {resp.status} {got!r}")
        req_stale = urllib.request.Request(
            pre_url,
            headers={"Range": common.RANGE_SLICE_HEADER, "If-Range": '"00000000000000000000000000000000"'},
        )
        with urllib.request.urlopen(req_stale, timeout=30) as resp:
            full_body = resp.read()
            if resp.status != 200 or full_body != common.RANGE_PAYLOAD:
                raise RuntimeError(f"stale If-Range expected 200 + full payload, got {resp.status} len={len(full_body)}")

    def head() -> None:
        resp = s3.head_object(Bucket=bucket, Key="range.txt")
        if resp["ContentLength"] != len(common.RANGE_PAYLOAD):
            raise RuntimeError(f"head ContentLength mismatch: {resp['ContentLength']}")

    def list_v2_prefix_delim() -> None:
        for k in ("dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"):
            s3.put_object(Bucket=bucket, Key=k, Body=common.SINGLE_PAYLOAD)
        resp = s3.list_objects_v2(Bucket=bucket, Prefix="dir/", Delimiter="/")
        prefixes = sorted(p["Prefix"] for p in resp.get("CommonPrefixes", []))
        keys = [o["Key"] for o in resp.get("Contents", [])]
        if prefixes != ["dir/a/", "dir/b/"] or keys != ["dir/top.txt"]:
            raise RuntimeError(f"unexpected list_objects_v2: prefixes={prefixes}, keys={keys}")

    def copy() -> None:
        s3.copy_object(Bucket=bucket, Key="copied.txt", CopySource={"Bucket": bucket, "Key": "single.txt"})
        body = s3.get_object(Bucket=bucket, Key="copied.txt")["Body"].read()
        if body != common.SINGLE_PAYLOAD:
            raise RuntimeError("copied content mismatch")

    def tagging() -> None:
        s3.put_object_tagging(Bucket=bucket, Key="single.txt", Tagging={"TagSet": [{"Key": "a", "Value": "1"}, {"Key": "b", "Value": "2"}]})
        got = s3.get_object_tagging(Bucket=bucket, Key="single.txt")
        tags = {t["Key"]: t["Value"] for t in got.get("TagSet", [])}
        if tags != {"a": "1", "b": "2"}:
            raise RuntimeError(f"unexpected tags: {tags}")
        s3.delete_object_tagging(Bucket=bucket, Key="single.txt")

    def presigned_get() -> None:
        url = s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": "single.txt"}, ExpiresIn=300)
        common.fetch_presigned_get(url)

    def versioned_delete() -> None:
        s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
        v1 = s3.put_object(Bucket=bucket, Key="ver.txt", Body=b"v1")["VersionId"]
        v2 = s3.put_object(Bucket=bucket, Key="ver.txt", Body=b"v2")["VersionId"]
        d = s3.delete_object(Bucket=bucket, Key="ver.txt")
        if not d.get("DeleteMarker"):
            raise RuntimeError(f"expected DeleteMarker, got {d}")
        try:
            s3.get_object(Bucket=bucket, Key="ver.txt")
            raise RuntimeError("plain GET after delete marker unexpectedly succeeded")
        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = exc.response.get("Error", {}).get("Code")
            if status != 404 or code != "NoSuchKey":
                raise RuntimeError(f"expected 404 NoSuchKey after delete marker, got {status}/{code}") from exc
        if s3.get_object(Bucket=bucket, Key="ver.txt", VersionId=v2)["Body"].read() != b"v2":
            raise RuntimeError("versioned GET v2 mismatch")
        s3.delete_object(Bucket=bucket, Key="ver.txt", VersionId=v1)

    def delete_bucket() -> None:
        resp = s3.list_object_versions(Bucket=bucket)
        items = resp.get("Versions", []) + resp.get("DeleteMarkers", [])
        if items:
            s3.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": i["Key"], "VersionId": i["VersionId"]} for i in items]},
            )
        s3.delete_bucket(Bucket=bucket)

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
