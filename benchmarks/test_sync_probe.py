"""Tests for benchmarks/sync_probe.py (#555)."""
import ctypes
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

BENCH_DIR = str(Path(__file__).resolve().parent)
if BENCH_DIR not in sys.path:
    sys.path.insert(0, BENCH_DIR)

import sync_probe  # noqa: E402


class SyncProbeTests(unittest.TestCase):
    def test_failed_flush_reports_code_and_message_and_continues(self):
        flush_err_cls = getattr(sync_probe, "FlushError", OSError)
        calls = []

        def fake_flush(fd):
            calls.append(fd)
            if len(calls) == 1:
                raise flush_err_cls(1117, "The request could not be performed because of an I/O device error.")

        mini_variants = [
            ("f1_grow", "flush, growing", 1, False, False),
            ("f1_pre", "flush, preallocated", 1, True, False),
        ]

        with tempfile.TemporaryDirectory() as td:
            d1 = os.path.join(td, "dir1")
            d2 = os.path.join(td, "dir2")
            os.makedirs(d1)
            os.makedirs(d2)
            report_path = os.path.join(td, "report.md")

            target = "flush_fd" if hasattr(sync_probe, "flush_fd") else None
            flush_ctx = (
                mock.patch.object(sync_probe, target, side_effect=fake_flush)
                if target
                else mock.patch.object(os, "fsync", side_effect=fake_flush)
            )
            with mock.patch.object(sync_probe, "VARIANTS", mini_variants), \
                 mock.patch.object(sync_probe, "CONTENDED", []), \
                 flush_ctx:
                rc = sync_probe.main(["--dir", d1, "--dir", d2, "--count", "2", "--report", report_path])

            self.assertEqual(rc, 0)
            text = Path(report_path).read_text(encoding="utf-8")
            self.assertIn(
                "| flush, growing | flush failed: 1117 The request could not be performed because of an I/O device error. | | |",
                text,
            )
            # Both next variant in dir1 and both variants in dir2 ran.
            lines = text.splitlines()
            dir1_pre = [l for l in lines if l.startswith("| flush, preallocated |")]
            self.assertEqual(len(dir1_pre), 2, f"expected 2 preallocated rows across 2 dirs, got:\n{text}")
            for row in dir1_pre:
                self.assertNotIn("flush failed", row)

    def test_windows_flush_fd_captures_last_error(self):
        self.assertTrue(hasattr(sync_probe, "flush_fd"), "sync_probe.flush_fd helper missing")
        fake_k32 = types.SimpleNamespace(FlushFileBuffers=mock.MagicMock(return_value=0))
        fake_msvcrt = types.SimpleNamespace(get_osfhandle=mock.MagicMock(return_value=1234))

        with mock.patch.object(os, "name", "nt"), \
             mock.patch.object(ctypes, "WinDLL", return_value=fake_k32, create=True), \
             mock.patch.object(ctypes, "get_last_error", return_value=5, create=True), \
             mock.patch.object(ctypes, "FormatError", return_value="Access is denied.\r\n", create=True), \
             mock.patch.dict(sys.modules, {"msvcrt": fake_msvcrt}):
            with self.assertRaises(sync_probe.FlushError) as ctx:
                sync_probe.flush_fd(99)

        self.assertEqual(ctx.exception.code, 5)
        self.assertEqual(ctx.exception.message, "Access is denied.")
        self.assertEqual(str(ctx.exception), "flush failed: 5 Access is denied.")


if __name__ == "__main__":
    unittest.main()
