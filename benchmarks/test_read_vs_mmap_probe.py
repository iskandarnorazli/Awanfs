"""Tests for benchmarks/read_vs_mmap_probe.py (#684)."""
import contextlib
import io
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

BENCH_DIR = str(Path(__file__).resolve().parent)
if BENCH_DIR not in sys.path:
    sys.path.insert(0, BENCH_DIR)

import read_vs_mmap_probe  # noqa: E402


SAMPLE_OUTPUT = "\n".join([
    "os=windows arch=x86_64 file_bytes=50331648 block_bytes=4096 ops=100000 seed=42",
    "seek_read median_ns=1800 p99_ns=4200 mean_ns=1950.50 total_ms=195.05 checksum=987654321",
    "mmap_copy median_ns=200 p99_ns=500 mean_ns=185.25 total_ms=18.53 checksum=987654321",
    "ratio median_x=9.00 p99_x=8.40 mean_x=10.53",
])


class ReadVsMmapProbeTests(unittest.TestCase):
    def test_parse_probe_output_valid(self):
        parsed = read_vs_mmap_probe.parse_probe_output(SAMPLE_OUTPUT)
        self.assertEqual(parsed["os"], "windows")
        self.assertEqual(parsed["arch"], "x86_64")
        self.assertEqual(parsed["file_bytes"], 50331648)
        self.assertEqual(parsed["block_bytes"], 4096)
        self.assertEqual(parsed["ops"], 100000)
        self.assertEqual(parsed["seek_read"]["median_ns"], 1800)
        self.assertEqual(parsed["seek_read"]["p99_ns"], 4200)
        self.assertAlmostEqual(parsed["seek_read"]["mean_ns"], 1950.50)
        self.assertEqual(parsed["mmap_copy"]["median_ns"], 200)
        self.assertEqual(parsed["mmap_copy"]["p99_ns"], 500)
        self.assertAlmostEqual(parsed["mmap_copy"]["mean_ns"], 185.25)
        self.assertAlmostEqual(parsed["ratio"]["median_x"], 9.00)

    def test_parse_probe_output_rejects_checksum_mismatch(self):
        bad = SAMPLE_OUTPUT.replace("mmap_copy median_ns=200 p99_ns=500 mean_ns=185.25 total_ms=18.53 checksum=987654321",
                                    "mmap_copy median_ns=200 p99_ns=500 mean_ns=185.25 total_ms=18.53 checksum=111111111")
        with self.assertRaises(ValueError):
            read_vs_mmap_probe.parse_probe_output(bad)

    def test_parse_probe_output_rejects_missing_lines(self):
        with self.assertRaises(ValueError):
            read_vs_mmap_probe.parse_probe_output("os=linux arch=x86_64\n")

    def test_render_markdown_contains_command_and_metrics(self):
        parsed = read_vs_mmap_probe.parse_probe_output(SAMPLE_OUTPUT)
        md = read_vs_mmap_probe.render_markdown(
            parsed,
            "python benchmarks/read_vs_mmap_probe.py --ops 100000 --file-mib 48",
        )
        self.assertTrue(md.startswith("Command: `python benchmarks/read_vs_mmap_probe.py --ops 100000 --file-mib 48`"))
        self.assertIn("seek_read / pread", md)
        self.assertIn("mmap copy", md)
        self.assertIn("1800", md)
        self.assertIn("4200", md)
        self.assertIn("200", md)
        self.assertIn("500", md)
        self.assertIn("9.00x", md)

    def test_end_to_end_smoke_with_rustc(self):
        if shutil.which("rustc") is None:
            self.skipTest("rustc not found on PATH")
        with tempfile.TemporaryDirectory() as td:
            report_path = os.path.join(td, "e1_smoke.md")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = read_vs_mmap_probe.main([
                    "--dir", td,
                    "--file-mib", "1",
                    "--ops", "200",
                    "--report", report_path,
                ])
            self.assertEqual(rc, 0)
            text = Path(report_path).read_text(encoding="utf-8")
            self.assertTrue(text.startswith("Command: `"))
            self.assertIn("| Method | Median (ns/op) | P99 (ns/op) | Mean (ns/op) | Total (ms) |", text)
            self.assertIn("seek_read / pread", text)
            self.assertIn("mmap copy", text)


if __name__ == "__main__":
    unittest.main()
