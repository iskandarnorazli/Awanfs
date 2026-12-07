"""Tests for scripts/export_bench_data.py (#728).

Verifies that every benchmark point exported for the interactive site/docs charts
traces programmatically to committed files in measurements/ and their CI run IDs,
that unmeasured cells stay explicitly "not_measured" without invented numbers,
and that the committed docs/assets/bench-data.js matches the exporter output.

    python3 scripts/test_export_bench_data.py
"""
import json
import os
import re
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import export_bench_data as ebd  # noqa: E402


class TestExportBenchData(unittest.TestCase):
    def test_parses_multistore_json_and_preserves_run_id_and_not_measured(self):
        payload = ebd.build_dataset(ROOT)
        self.assertEqual(payload["schema_version"], 1)
        self.assertIn("multistore-47664674400", payload["sources"])
        src = payload["sources"]["multistore-47664674400"]
        self.assertEqual(src["run_id"], "47664674400")
        self.assertEqual(src["source_file"], "measurements/multistore-s3.json")

        with open(os.path.join(ROOT, "measurements", "multistore-s3.json"), encoding="utf-8") as fh:
            raw = json.load(fh)
        ms_recs = [r for r in payload["records"] if r["source_id"] == "multistore-47664674400"]
        self.assertEqual(len(ms_recs), len(raw["records"]))

        # Verify an exact measured cell matches multistore-s3.json verbatim
        raw_sample = next(
            r for r in raw["records"]
            if r["store"] == "AwanFS" and r["op"] == "PUT" and r["size"] == "64KiB" and r["cores"] == 4 and r["concurrency"] == 64
        )
        exp_sample = next(
            r for r in ms_recs
            if r["store"] == "AwanFS" and r["op"] == "PUT" and r["size"] == "64KiB" and r["cores"] == 4 and r["concurrency"] == 64
        )
        self.assertEqual(exp_sample["status"], "measured")
        self.assertAlmostEqual(exp_sample["mib_per_sec"], raw_sample["mib_per_sec"], places=6)
        self.assertAlmostEqual(exp_sample["ops_per_sec"], raw_sample["ops_per_sec"], places=6)
        self.assertEqual(exp_sample["run_id"], "47664674400")

        # Verify an unmeasured RAM-budget cell stays explicitly not_measured with zero invented numbers
        unmeasured = [
            r for r in ms_recs
            if r["op"] == "PUT" and r["size"] == "1GiB" and r["concurrency"] == 64
        ]
        self.assertEqual(len(unmeasured), 21)  # 7 stores * 3 core counts
        for rec in unmeasured:
            self.assertEqual(rec["status"], "not_measured")
            self.assertIsNone(rec["mib_per_sec"])
            self.assertIsNone(rec["ops_per_sec"])
            self.assertTrue(rec["reason"])

    def test_parses_mixed_range_get_ratio_and_c256_with_provenance(self):
        payload = ebd.build_dataset(ROOT)
        recs = payload["records"]

        # Mixed concurrency sweep from 2026-11-14-ci-full-matrix.md (run 43537255399)
        mixed_64k = [
            r for r in recs
            if r["op"] == "Mixed" and r["size"] == "64KiB" and r["cores"] == 4 and r["source_id"] == "ci-full-43537255399"
        ]
        concs = sorted(set(r["concurrency"] for r in mixed_64k))
        self.assertEqual(concs, [8, 32, 64, 128])
        awan_c128 = next(r for r in mixed_64k if r["store"] == "AwanFS" and r["concurrency"] == 128)
        self.assertEqual(awan_c128["run_id"], "43537255399")
        self.assertAlmostEqual(awan_c128["mib_per_sec"], 273.0, places=2)
        self.assertAlmostEqual(awan_c128["ops_per_sec"], 4368.3, places=2)

        # Range GET from ci-full-matrix (run 43537255399) and ratio_2026-11-13 (run 43400978818)
        range_ci = next(
            r for r in recs
            if r["op"] == "Range GET" and r["size"] == "64KiB" and r["cores"] == 4 and r["concurrency"] == 64 and r["store"] == "RustFS"
        )
        self.assertEqual(range_ci["run_id"], "43537255399")
        self.assertAlmostEqual(range_ci["mib_per_sec"], 16.6, places=2)

        range_ratio = next(
            r for r in recs
            if r["op"] == "Range GET" and r["size"] == "4KiB" and r["cores"] == 4 and r["concurrency"] == 16 and r["store"] == "AwanFS"
        )
        self.assertEqual(range_ratio["run_id"], "43400978818")
        self.assertAlmostEqual(range_ratio["mib_per_sec"], 33.70, places=2)

        # C=256 AwanFS 4KiB from 2026-12-03-558-hot-path-allocs.md (run 46988022593)
        c256 = next(
            r for r in recs
            if r["op"] == "PUT" and r["size"] == "4KiB" and r["cores"] == 4 and r["concurrency"] == 256 and r["store"] == "AwanFS"
        )
        self.assertEqual(c256["run_id"], "46988022593")
        self.assertAlmostEqual(c256["ops_per_sec"], 11116.0, places=1)

    def test_every_record_traces_to_existing_source_file_and_run_id(self):
        payload = ebd.build_dataset(ROOT)
        for rec in payload["records"]:
            sid = rec["source_id"]
            self.assertIn(sid, payload["sources"])
            src = payload["sources"][sid]
            self.assertEqual(rec["run_id"], src["run_id"])
            self.assertEqual(rec["source_file"], src["source_file"])
            full_path = os.path.join(ROOT, src["source_file"])
            self.assertTrue(os.path.isfile(full_path), f"Missing source file {src['source_file']}")
            with open(full_path, encoding="utf-8") as fh:
                txt = fh.read()
            self.assertIn(src["run_id"], txt, f"Run ID {src['run_id']} not found in {src['source_file']}")

    def test_hero_bars_trace_to_ratio_and_edge_reports(self):
        payload = ebd.build_dataset(ROOT)
        hero = payload["hero_ratio_bars"]
        self.assertEqual(len(hero), 6)
        put_64k = next(h for h in hero if h["workload"] == "put_64k")
        self.assertEqual(put_64k["run_id"], "43400978818")
        self.assertAlmostEqual(put_64k["awanfs_mib_s"], 156.32, places=2)
        self.assertAlmostEqual(put_64k["minio_mib_s"], 49.70, places=2)
        self.assertAlmostEqual(put_64k["ratio"], 3.15, places=2)

    def test_committed_js_matches_exporter_output(self):
        js_path = os.path.join(ROOT, "docs", "assets", "bench-data.js")
        self.assertTrue(os.path.isfile(js_path), "docs/assets/bench-data.js must exist")
        expected_js = ebd.render_js(ebd.build_dataset(ROOT))
        with open(js_path, encoding="utf-8") as fh:
            actual_js = fh.read()
        self.assertEqual(actual_js, expected_js, "docs/assets/bench-data.js is out of date; run scripts/export_bench_data.py")

    def test_missing_required_source_raises_clean_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                ebd.build_dataset(tmp)

    def test_high_contrast_svgs_do_not_use_pale_invisible_bar_fills(self):
        for name in (
            "bench-throughput-light.svg",
            "bench-throughput-dark.svg",
            "bench-memory-light.svg",
            "bench-memory-dark.svg",
        ):
            svg_path = os.path.join(ROOT, "docs", "assets", name)
            self.assertTrue(os.path.isfile(svg_path), f"Missing {svg_path}")
            with open(svg_path, encoding="utf-8") as fh:
                txt = fh.read()
            # Ensure pale grey low-contrast bar fills from #623 were replaced
            self.assertNotRegex(txt, r'<rect[^>]+fill="#e2e8f0"', f"{name} still uses low-contrast #e2e8f0 bar fill")
            self.assertNotRegex(txt, r'<rect[^>]+fill="#2a2d38"', f"{name} still uses low-contrast #2a2d38 bar fill")

    def test_benchmarks_md_removes_16_core_laptop_section(self):
        bench_md = os.path.join(ROOT, "docs", "benchmarks.md")
        with open(bench_md, encoding="utf-8") as fh:
            txt = fh.read()
        self.assertNotIn("16-Core Laptop Benchmark", txt)
        self.assertNotIn("Not measured in [`measurements/2026-11-18-market-claims.md`]", txt)

        readme_md = os.path.join(ROOT, "README.md")
        with open(readme_md, encoding="utf-8") as fh:
            readme = fh.read()
        self.assertNotIn("16-core comparison", readme)
        self.assertIn("interactive multi-store scaling explorer", readme)

    def test_bench_charts_renders_stepped_range_sliders(self):
        js_path = os.path.join(ROOT, "docs", "assets", "bench-charts.js")
        with open(js_path, encoding="utf-8") as fh:
            js = fh.read()
        self.assertIn('<input type="range"', js)
        for key, label in (("size", "Object Size"), ("concurrency", "Concurrency"), ("cores", "Server Cores")):
            self.assertIn(label, js)
            self.assertRegex(js, rf'data-slider="{key}"|renderSlider\([^)]*"{key}"')
        self.assertIn("data-slider-tick", js)
        self.assertIn('"input"', js)

        css_path = os.path.join(ROOT, "docs", "assets", "bench-charts.css")
        with open(css_path, encoding="utf-8") as fh:
            css = fh.read()
        self.assertIn("awan-range-input", css)
        self.assertIn("::-webkit-slider-thumb", css)
        self.assertIn("::-moz-range-thumb", css)


if __name__ == "__main__":
    unittest.main()
