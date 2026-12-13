"""Unit and negative-control self-tests for tests/real-clients (#770)."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import common  # noqa: E402
import run_all  # noqa: E402


class TestRealClientsHelpers(unittest.TestCase):
    def test_verify_directory_hashes_passes_for_identical_trees(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            a = Path(tmp) / "a"
            b = Path(tmp) / "b"
            (a / "nested").mkdir(parents=True)
            (b / "nested").mkdir(parents=True)
            data = common.deterministic_bytes(1, 65536)
            (a / "nested" / "blob.bin").write_bytes(data)
            (b / "nested" / "blob.bin").write_bytes(data)
            (a / "empty.txt").write_bytes(b"")
            (b / "empty.txt").write_bytes(b"")
            common.verify_directory_hashes(a, b)

    def test_verify_directory_hashes_negative_control_corrupted_byte(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            a = Path(tmp) / "a"
            b = Path(tmp) / "b"
            a.mkdir()
            b.mkdir()
            data = bytearray(common.deterministic_bytes(2, 4096))
            (a / "file.bin").write_bytes(bytes(data))
            data[100] ^= 0xFF
            (b / "file.bin").write_bytes(bytes(data))
            with self.assertRaisesRegex(RuntimeError, "mismatched="):
                common.verify_directory_hashes(a, b)

    def test_verify_directory_hashes_negative_control_missing_or_extra_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            a = Path(tmp) / "a"
            b = Path(tmp) / "b"
            a.mkdir()
            b.mkdir()
            (a / "keep.txt").write_text("ok", encoding="utf-8")
            (a / "gone.txt").write_text("deleted", encoding="utf-8")
            (b / "keep.txt").write_text("ok", encoding="utf-8")
            (b / "extra.txt").write_text("unexpected", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "missing=.*extra="):
                common.verify_directory_hashes(a, b)

    def test_evaluate_results_passes_when_all_suites_succeed(self) -> None:
        records = [
            {"suite": "restic", "version": "restic 0.17.3", "step": "restore", "ok": True, "elapsed_s": 1.2, "error": None},
            {"suite": "duckdb", "version": "duckdb/1.1", "step": "query", "ok": True, "elapsed_s": 0.8, "error": None},
        ]
        ok, failures = run_all.evaluate_results(["restic", "duckdb"], records)
        self.assertTrue(ok)
        self.assertEqual(failures, [])

    def test_evaluate_results_negative_control_detects_step_failure(self) -> None:
        records = [
            {"suite": "restic", "version": "restic 0.17.3", "step": "check_read_data", "ok": False, "elapsed_s": 1.0, "error": "pack checksum mismatch"},
        ]
        ok, failures = run_all.evaluate_results(["restic"], records)
        self.assertFalse(ok)
        self.assertEqual(len(failures), 1)
        self.assertIn("pack checksum mismatch", failures[0])

    def test_evaluate_results_negative_control_detects_missing_suite(self) -> None:
        records = [
            {"suite": "restic", "version": "restic 0.17.3", "step": "restore", "ok": True, "elapsed_s": 1.0, "error": None},
        ]
        ok, failures = run_all.evaluate_results(["restic", "duckdb"], records)
        self.assertFalse(ok)
        self.assertTrue(any("duckdb" in f for f in failures))

    def test_parse_suite_output_catches_nonzero_exit_without_failure_record(self) -> None:
        stdout = '{"suite":"boto3","version":"boto3/1.35","step":"put","ok":true,"elapsed_s":0.1,"error":null}\n'
        recs = run_all.parse_suite_output("boto3", stdout, "segfault", 139)
        self.assertTrue(any(not r["ok"] for r in recs))

    def test_render_summary_includes_pass_and_fail(self) -> None:
        records = [
            {"suite": "restic", "version": "restic 0.17.3", "step": "backup", "ok": True, "elapsed_s": 2.0, "error": None},
            {"suite": "rclone", "version": "rclone v1.68.2", "step": "check", "ok": False, "elapsed_s": 1.5, "error": "hash mismatch"},
        ]
        md = run_all.render_summary(["restic", "rclone"], records)
        self.assertIn("| `restic` |", md)
        self.assertIn("| PASS |", md)
        self.assertIn("| FAIL |", md)
        self.assertIn("hash mismatch", md)


if __name__ == "__main__":
    unittest.main()
