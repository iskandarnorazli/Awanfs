"""Real-world boto3 multipart, presigned PUT/GET, and SHA-256 checksum suite (#770)."""

import base64
import hashlib
import sys
import urllib.request
from pathlib import Path

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

SUITE = "boto3"


def sha256_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def main() -> int:
    cfg = common.env_config()
    bucket = cfg["bucket"]
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name=cfg["region"],
        config=Config(
            s3={"addressing_style": "path"},
            signature_version="s3v4",
            retries={"max_attempts": 1},
        ),
    )

    def version_fn() -> str:
        return f"boto3/{boto3.__version__}"

    def step_multipart_checksum_and_range() -> None:
        common.ensure_bucket(cfg)
        part1 = common.deterministic_bytes(301, 5 * 1024 * 1024)
        part2 = common.deterministic_bytes(302, 5 * 1024 * 1024)
        part3 = common.deterministic_bytes(303, 1 * 1024 * 1024)
        full = part1 + part2 + part3
        expected_sha = hashlib.sha256(full).hexdigest()

        key = "boto3/multipart-sha256.bin"
        upload_id = s3.create_multipart_upload(
            Bucket=bucket,
            Key=key,
            ChecksumAlgorithm="SHA256",
        )["UploadId"]
        parts = []
        for idx, data in enumerate((part1, part2, part3), start=1):
            ck = sha256_b64(data)
            resp = s3.upload_part(
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
                PartNumber=idx,
                Body=data,
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=ck,
            )
            parts.append({"PartNumber": idx, "ETag": resp["ETag"], "ChecksumSHA256": ck})
        s3.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )

        got = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        if hashlib.sha256(got).hexdigest() != expected_sha:
            raise RuntimeError("multipart full-body SHA-256 mismatch")

        # Cross-part-boundary range read (spans end of part 1 into start of part 2).
        start = 5 * 1024 * 1024 - 16
        end = 5 * 1024 * 1024 + 15
        rng = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{end}")["Body"].read()
        if rng != full[start : end + 1]:
            raise RuntimeError("cross-part-boundary range read mismatch")

    def step_presigned_put_and_get() -> None:
        key = "boto3/presigned-roundtrip.bin"
        payload = common.deterministic_bytes(304, 128 * 1024)
        put_url = s3.generate_presigned_url(
            "put_object",
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=300,
        )
        put_req = urllib.request.Request(put_url, data=payload, method="PUT")
        with urllib.request.urlopen(put_req, timeout=30) as resp:
            if resp.status not in (200, 204):
                raise RuntimeError(f"presigned PUT HTTP {resp.status}")

        get_url = s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=300,
        )
        with urllib.request.urlopen(urllib.request.Request(get_url, method="GET"), timeout=30) as resp:
            if resp.status != 200:
                raise RuntimeError(f"presigned GET HTTP {resp.status}")
            got = resp.read()
        if got != payload:
            raise RuntimeError("presigned PUT/GET payload mismatch")

    def step_checksum_single_and_negative_control() -> None:
        key = "boto3/checksum-single.bin"
        payload = common.deterministic_bytes(305, 64 * 1024)
        ck = sha256_b64(payload)
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload,
            ChecksumAlgorithm="SHA256",
            ChecksumSHA256=ck,
        )
        resp = s3.get_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
        if resp.get("ChecksumSHA256") != ck:
            raise RuntimeError(f"ChecksumSHA256 mismatch: expected {ck}, got {resp.get('ChecksumSHA256')!r}")
        if resp["Body"].read() != payload:
            raise RuntimeError("checksum single payload mismatch")

        # Negative control: deliberately wrong SHA-256 checksum must be rejected.
        bad_ck = sha256_b64(b"wrong-content-for-negative-control")
        try:
            s3.put_object(
                Bucket=bucket,
                Key="boto3/checksum-bad.bin",
                Body=payload,
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=bad_ck,
            )
        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = exc.response.get("Error", {}).get("Code")
            if status != 400 or code not in ("BadDigest", "InvalidRequest", "InvalidDigest"):
                raise RuntimeError(f"expected HTTP 400 BadDigest for bad checksum, got {status}/{code}: {exc}") from exc
        else:
            raise RuntimeError("negative control failed: AwanFS accepted a corrupted ChecksumSHA256")

    return common.run_steps(
        SUITE,
        version_fn,
        [
            ("multipart_checksum_and_range", step_multipart_checksum_and_range),
            ("presigned_put_and_get", step_presigned_put_and_get),
            ("checksum_single_and_negative_control", step_checksum_single_and_negative_control),
        ],
    )


if __name__ == "__main__":
    sys.exit(main())
