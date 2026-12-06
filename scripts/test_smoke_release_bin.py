"""Tests for scripts/smoke_release_bin.py (#652): the SigV4 signer against AWS's published test
vector, the checksum check, and the version comparison.

    python3 scripts/test_smoke_release_bin.py
"""

import hashlib
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

import smoke_release_bin as smoke  # noqa: E402


class Signer(unittest.TestCase):
    def test_aws_sigv4_test_suite_get_vanilla(self):
        # "get-vanilla" from the AWS SigV4 test suite, as the server's own tests keep it.
        fx = os.path.join(ROOT, "server", "tests", "fixtures", "sigv4", "v4", "get-vanilla")
        with open(os.path.join(fx, "context.json"), encoding="utf-8") as f:
            ctx = json.load(f)
        with open(os.path.join(fx, "header-signed-request.txt"), encoding="utf-8") as f:
            want = next(l for l in f.read().splitlines() if l.startswith("Authorization:"))[len("Authorization:"):]
        auth = smoke.authorization(
            method="GET",
            path="/",
            query="",
            headers={"host": "example.amazonaws.com", "x-amz-date": "20150830T123600Z"},
            payload_hash=hashlib.sha256(b"").hexdigest(),
            access_key=ctx["credentials"]["access_key_id"],
            secret_key=ctx["credentials"]["secret_access_key"],
            region=ctx["region"],
            service=ctx["service"],
        )
        self.assertEqual(auth, want)
        self.assertTrue(want.endswith("Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"))

    def test_signed_headers_are_sorted_and_lower_case(self):
        auth = smoke.authorization(
            method="PUT",
            path="/b/k",
            query="",
            headers={"X-Amz-Date": "20150830T123600Z", "Host": "h:1", "x-amz-content-sha256": "UNSIGNED-PAYLOAD"},
            payload_hash="UNSIGNED-PAYLOAD",
            access_key="a",
            secret_key="s",
            region="us-east-1",
            service="s3",
        )
        self.assertIn("SignedHeaders=host;x-amz-content-sha256;x-amz-date,", auth)


class Checksum(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.bin = os.path.join(self.dir, "awanfs-x")
        with open(self.bin, "wb") as f:
            f.write(b"binary bytes")

    def write_sum(self, digest):
        with open(self.bin + ".sha256", "w") as f:
            f.write(f"{digest}  awanfs-x\n")

    def test_a_matching_sum_passes(self):
        self.write_sum(hashlib.sha256(b"binary bytes").hexdigest())
        smoke.check_sha256(self.bin)

    def test_a_wrong_sum_fails(self):
        self.write_sum("0" * 64)
        with self.assertRaises(smoke.SmokeError):
            smoke.check_sha256(self.bin)

    def test_a_missing_sum_file_fails(self):
        with self.assertRaises(smoke.SmokeError):
            smoke.check_sha256(self.bin)


class Version(unittest.TestCase):
    LINE = "awanfs 0.1.0 (0123456789ab, format 3, x86_64-unknown-linux-gnu)"

    def test_the_tag_names_the_version(self):
        self.assertEqual(smoke.expected_version("v0.1.0", None), "0.1.0")
        smoke.check_version(self.LINE, "0.1.0")

    def test_without_a_tag_the_cargo_version_counts(self):
        self.assertEqual(smoke.expected_version("main", '[package]\nname = "awanfs"\nversion = "0.1.0"\n'), "0.1.0")

    def test_another_version_fails(self):
        with self.assertRaises(smoke.SmokeError):
            smoke.check_version(self.LINE, "0.2.0")

    def test_a_line_that_is_not_a_version_fails(self):
        with self.assertRaises(smoke.SmokeError):
            smoke.check_version("S3 Storage Server listening on http://127.0.0.1:9000", "0.1.0")


if __name__ == "__main__":
    unittest.main()
