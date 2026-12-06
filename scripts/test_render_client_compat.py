"""Tests for scripts/render_client_compat.py (#670).

    python3 scripts/test_render_client_compat.py
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import render_client_compat as r  # noqa: E402

CLIENTS = (
    "aws-cli",
    "boto3",
    "rclone",
    "s3cmd",
    "mc",
    "go-sdk",
    "js-sdk",
    "java-sdk",
    "dotnet-sdk",
    "rust-sdk",
)

TASKS = (
    "create_bucket",
    "put_single",
    "put_multipart_20mib",
    "get_range",
    "head",
    "list_v2_prefix_delim",
    "copy",
    "tagging",
    "presigned_get",
    "versioned_delete",
    "delete_bucket",
)


def make_all_pass_records(skip_clients=(), fail_cell=None):
    records = []
    for c in CLIENTS:
        if c in skip_clients:
            continue
        ver = f"{c}-1.0.0"
        for t in TASKS:
            if fail_cell and fail_cell[0] == c and fail_cell[1] == t:
                records.append({
                    "client": c,
                    "version": ver,
                    "task": t,
                    "ok": False,
                    "error": fail_cell[2],
                })
            else:
                records.append({
                    "client": c,
                    "version": ver,
                    "task": t,
                    "ok": True,
                    "error": None,
                })
    return records


class RenderClientCompatTests(unittest.TestCase):
    def test_all_pass(self):
        records = make_all_pass_records()
        md = r.render(records, run_id="99001122", date="2026-12-06")
        self.assertIn("99001122", md)
        self.assertIn("2026-12-06", md)
        self.assertIn("110 passed, 0 failed, 0 not run", md)
        for c in CLIENTS:
            self.assertIn(f"| {c} | {c}-1.0.0 | 11 | 0 | 0 |", md)
        for t in TASKS:
            row = next(line for line in md.splitlines() if line.startswith(f"| {t} |"))
            self.assertEqual(row.count(" pass |"), len(CLIENTS))
        self.assertNotIn("not run", md.split("## Task matrix", 1)[1])

    def test_one_failure_shown_with_error(self):
        err = "403 AccessDenied: presigned URL rejected"
        records = make_all_pass_records(fail_cell=("boto3", "presigned_get", err))
        md = r.render(records, run_id="99001123", date="2026-12-06")
        self.assertIn("109 passed, 1 failed, 0 not run", md)
        self.assertIn("| boto3 | boto3-1.0.0 | 10 | 1 | 0 |", md)
        presign_row = next(line for line in md.splitlines() if line.startswith("| presigned_get |"))
        self.assertIn("FAIL", presign_row)
        self.assertIn("## Errors", md)
        self.assertIn("boto3", md.split("## Errors", 1)[1])
        self.assertIn("presigned_get", md.split("## Errors", 1)[1])
        self.assertIn(err, md.split("## Errors", 1)[1])

    def test_missing_client_shown_as_not_run(self):
        records = make_all_pass_records(skip_clients=("rust-sdk",))
        md = r.render(records, run_id="99001124", date="2026-12-06")
        self.assertIn("99 passed, 0 failed, 11 not run", md)
        self.assertIn("| rust-sdk | not run | 0 | 0 | 11 |", md)
        for t in TASKS:
            row = next(line for line in md.splitlines() if line.startswith(f"| {t} |"))
            self.assertTrue(row.endswith(" not run |"), f"expected not run at end of {row!r}")

    def test_mint_summary_json_and_text(self):
        records = make_all_pass_records()
        mint_jsonl = "\n".join([
            json.dumps({"name": "aws-sdk-go-v2", "function": "testPut", "status": "PASS"}),
            "Dependency validation complete",
            json.dumps({"name": "aws-sdk-go-v2", "function": "testSelect", "status": "FAIL"}),
            json.dumps({"name": "minio-py", "function": "statObject", "status": "NA"}),
        ])
        md_json = r.render(records, run_id="1", date="2026-12-06", mint_summary_text=mint_jsonl)
        self.assertIn("## MinIO Mint summary", md_json)
        self.assertIn("3 Mint tests: 1 passed, 1 failed, 1 skipped.", md_json)
        self.assertIn("| aws-sdk-go-v2 | 1 | 1 | 0 | 2 |", md_json)
        self.assertIn("| minio-py | 0 | 0 | 1 | 1 |", md_json)
        self.assertNotIn("Dependency validation complete", md_json)

        mint_md = "# MinIO Mint against AwanFS\n\n380 tests: 300 passed, 50 failed, 30 skipped.\n"
        md_text = r.render(records, run_id="1", date="2026-12-06", mint_summary_text=mint_md)
        self.assertIn("## MinIO Mint summary", md_text)
        self.assertIn("380 tests: 300 passed, 50 failed, 30 skipped.", md_text)

    def test_matrix_diff_ignores_run_id_and_date(self):
        r1 = make_all_pass_records()
        md1 = r.render(r1, run_id="100", date="2026-12-05")
        md2 = r.render(r1, run_id="200", date="2026-12-06")
        self.assertFalse(r.pages_differ(md1, md2))

        r3 = make_all_pass_records(fail_cell=("mc", "copy", "boom"))
        md3 = r.render(r3, run_id="200", date="2026-12-06")
        self.assertTrue(r.pages_differ(md1, md3))

    def test_unrecorded_failures_gate(self):
        records = make_all_pass_records(fail_cell=("s3cmd", "presigned_get", "403"))
        self.assertEqual(len(r.unrecorded_failures(records)), 1)
        self.assertEqual(
            len(r.unrecorded_failures(records, known_failures={("s3cmd", "presigned_get")})),
            0,
        )
        missing = make_all_pass_records(skip_clients=("go-sdk",))
        self.assertTrue(len(r.unrecorded_failures(missing)) > 0)

    def test_cli_writes_output_file(self):
        records = make_all_pass_records()
        with tempfile.TemporaryDirectory() as tmp:
            inp = Path(tmp) / "results.jsonl"
            out = Path(tmp) / "compat.md"
            inp.write_text("\n".join(json.dumps(rec) for rec in records) + "\n", encoding="utf-8")
            script = Path(__file__).resolve().parent / "render_client_compat.py"
            proc = subprocess.run(
                [sys.executable, str(script), str(inp), "--output", str(out), "--run-id", "555", "--date", "2026-12-06"],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            text = out.read_text(encoding="utf-8")
            self.assertIn("555", text)
            self.assertIn("110 passed, 0 failed, 0 not run", text)


if __name__ == "__main__":
    unittest.main()
