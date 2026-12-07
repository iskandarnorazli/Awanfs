"""Tests for scripts/export_bench_data.py (#728).

Verifies that every benchmark point exported for the interactive site/docs charts
traces programmatically to committed files in measurements/ and their CI run IDs,
that unmeasured cells stay explicitly "not_measured" without invented numbers,
and that the committed docs/assets/bench-data.js matches the exporter output.

    python3 scripts/test_export_bench_data.py
"""
import glob
import json
import os
import re
import shutil
import subprocess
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
            if r["op"] == "Range GET" and r["size"] == "64KiB" and r["cores"] == 4 and r["concurrency"] == 64 and r["store"] == "RustFS" and r["source_id"] == "ci-full-43537255399"
        )
        self.assertEqual(range_ci["run_id"], "43537255399")
        self.assertAlmostEqual(range_ci["mib_per_sec"], 16.6, places=2)

        range_ratio = next(
            r for r in recs
            if r["op"] == "Range GET" and r["size"] == "4KiB" and r["cores"] == 4 and r["concurrency"] == 16 and r["store"] == "AwanFS" and r["source_id"] == "ratio-43400978818"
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

    def test_extended_sources_use_single_run_urls_without_commas(self):
        payload = ebd.build_dataset(ROOT)
        for sid, src in payload["sources"].items():
            self.assertNotIn(",", src["run_id"], f"Source {sid} run_id must be a single run ID: {src['run_id']}")
            self.assertNotIn(",", src["run_url"], f"Source {sid} run_url must not contain commas: {src['run_url']}")
            self.assertRegex(
                src["run_url"],
                r"^https://github\.com/iskandarnorazli/Awanfs/actions/runs/\d+$",
                f"Source {sid} has invalid run_url: {src['run_url']}",
            )
            self.assertEqual(src["run_url"], f"{ebd.REPO_RUNS_URL}/{src['run_id']}")

        ext_recs = [
            r for r in payload["records"]
            if r["source_file"] == "measurements/multistore-s3-extended.json"
        ]
        self.assertEqual(len(ext_recs), 1638)
        for rec in ext_recs:
            expected_run = "47752826217" if rec["op"] in ("PUT", "GET") else "47752830982"
            self.assertEqual(rec["run_id"], expected_run)
            self.assertEqual(payload["sources"][rec["source_id"]]["run_id"], expected_run)
            self.assertEqual(
                payload["sources"][rec["source_id"]]["run_url"],
                f"{ebd.REPO_RUNS_URL}/{expected_run}",
            )

    def test_measured_multistore_records_come_after_legacy_while_unmeasured_come_before(self):
        payload = ebd.build_dataset(ROOT)
        recs = payload["records"]

        # Simulate bench-charts.js last-wins index build
        last_by_key = {}
        for rec in recs:
            key = (rec["op"], rec["size"], rec["cores"], rec["concurrency"], rec["store"])
            last_by_key[key] = rec

        # Extended Dec 7 measured 7-store Mixed & Range GET must win over Nov 13/14 legacy rows
        self.assertEqual(last_by_key[("Mixed", "64KiB", 4, 64, "AwanFS")]["run_id"], "47752830982")
        self.assertEqual(last_by_key[("Range GET", "64KiB", 4, 64, "RustFS")]["run_id"], "47752830982")
        self.assertEqual(last_by_key[("Range GET", "4KiB", 4, 16, "AwanFS")]["run_id"], "47752830982")

        # Unmeasured multistore cells must appear before any measured legacy rows (e.g. AwanFS C=256 / Mixed C=128)
        first_legacy_idx = next(
            i for i, r in enumerate(recs)
            if r["source_file"] != "measurements/multistore-s3.json"
            and r["source_file"] != "measurements/multistore-s3-extended.json"
        )
        unmeasured_ms_indices = [
            i for i, r in enumerate(recs)
            if r["source_file"] in ("measurements/multistore-s3.json", "measurements/multistore-s3-extended.json")
            and r["status"] != "measured"
        ]
        self.assertTrue(unmeasured_ms_indices)
        self.assertLess(max(unmeasured_ms_indices), first_legacy_idx)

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

    def test_merges_supplementary_multistore_files_with_measured_precedence(self):
        with tempfile.TemporaryDirectory() as tmp:
            mdir = os.path.join(tmp, "measurements")
            os.makedirs(mdir)
            stores_meta = [
                {"store": "AwanFS", "version": "0.1.0", "default_durability": "sync", "put_waits_for_sync": True},
                {"store": "MinIO", "version": "2025", "default_durability": "nosync", "put_waits_for_sync": False},
            ]
            with open(os.path.join(mdir, "multistore-s3.json"), "w", encoding="utf-8") as fh:
                json.dump({
                    "run_id": "1001",
                    "generated_utc": "2026-12-06T00:00:00Z",
                    "machine": {"hostname": "linux-a", "logical_cores": 4, "cpu_model": "EPYC"},
                    "stores_metadata": stores_meta,
                    "records": [
                        {"store": "AwanFS", "op": "PUT", "size": "64KiB", "cores": 4, "concurrency": 64, "status": "measured", "mib_per_sec": 150.0, "ops_per_sec": 2400.0},
                        {"store": "AwanFS", "op": "PUT", "size": "1GiB", "cores": 4, "concurrency": 64, "status": "not_measured", "reason": "RAM budget"},
                        {"store": "AwanFS", "op": "Mixed", "size": "64KiB", "cores": 4, "concurrency": 64, "status": "not_measured", "reason": "base unmeasured"},
                    ],
                }, fh)
            with open(os.path.join(mdir, "multistore-s3-extended.json"), "w", encoding="utf-8") as fh:
                json.dump({
                    "run_id": "2002",
                    "generated_utc": "2026-12-07T00:00:00Z",
                    "machine": {"hostname": "linux-b", "logical_cores": 4, "cpu_model": "Xeon"},
                    "stores_metadata": stores_meta,
                    "records": [
                        {"store": "AwanFS", "op": "PUT", "size": "64KiB", "cores": 4, "concurrency": 64, "status": "not_measured", "reason": "skipped in extended"},
                        {"store": "AwanFS", "op": "Mixed", "size": "64KiB", "cores": 4, "concurrency": 64, "status": "measured", "mib_per_sec": 260.0, "ops_per_sec": 4160.0},
                        {"store": "MinIO", "op": "Range GET", "size": "4KiB", "cores": 4, "concurrency": 16, "status": "measured", "mib_per_sec": 30.0, "ops_per_sec": 7680.0},
                    ],
                }, fh)
            with open(os.path.join(mdir, "multistore-s3-part2.json"), "w", encoding="utf-8") as fh:
                json.dump({
                    "run_id": "3003",
                    "generated_utc": "2026-12-07T01:00:00Z",
                    "machine": {"hostname": "linux-c", "logical_cores": 4, "cpu_model": "Xeon"},
                    "stores_metadata": stores_meta,
                    "records": [
                        {"store": "AwanFS", "op": "PUT", "size": "1GiB", "cores": 4, "concurrency": 64, "status": "measured", "mib_per_sec": 400.0, "ops_per_sec": 400.0},
                    ],
                }, fh)

            sources, _, records = ebd._parse_multistore(tmp)
            self.assertEqual(len(sources), 3)
            self.assertIn("multistore-1001", sources)
            self.assertIn("multistore-s3-extended-2002", sources)
            self.assertIn("multistore-s3-part2-3003", sources)
            self.assertEqual(sources["multistore-s3-extended-2002"]["source_file"], "measurements/multistore-s3-extended.json")
            self.assertEqual(sources["multistore-s3-extended-2002"]["run_id"], "2002")

            by_key = {
                (r["op"], r["size"], r["cores"], r["concurrency"], r["store"]): r
                for r in records
            }
            self.assertEqual(len(records), 4)

            # Existing measured cell must NOT be overwritten by a later not_measured record
            put_64k = by_key[("PUT", "64KiB", 4, 64, "AwanFS")]
            self.assertEqual(put_64k["status"], "measured")
            self.assertAlmostEqual(put_64k["mib_per_sec"], 150.0)
            self.assertEqual(put_64k["source_id"], "multistore-1001")
            self.assertEqual(put_64k["run_id"], "1001")
            self.assertEqual(put_64k["source_file"], "measurements/multistore-s3.json")

            # Measured record in extended file replaces not_measured record in primary
            mixed_64k = by_key[("Mixed", "64KiB", 4, 64, "AwanFS")]
            self.assertEqual(mixed_64k["status"], "measured")
            self.assertAlmostEqual(mixed_64k["mib_per_sec"], 260.0)
            self.assertEqual(mixed_64k["source_id"], "multistore-s3-extended-2002")
            self.assertEqual(mixed_64k["run_id"], "2002")
            self.assertEqual(mixed_64k["source_file"], "measurements/multistore-s3-extended.json")

            put_1g = by_key[("PUT", "1GiB", 4, 64, "AwanFS")]
            self.assertEqual(put_1g["status"], "measured")
            self.assertAlmostEqual(put_1g["mib_per_sec"], 400.0)
            self.assertEqual(put_1g["source_id"], "multistore-s3-part2-3003")
            self.assertEqual(put_1g["run_id"], "3003")
            self.assertEqual(put_1g["source_file"], "measurements/multistore-s3-part2.json")

            range_4k = by_key[("Range GET", "4KiB", 4, 16, "MinIO")]
            self.assertEqual(range_4k["status"], "measured")
            self.assertEqual(range_4k["source_id"], "multistore-s3-extended-2002")

    def test_check_flag_verifies_output_without_overwriting(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_path = os.path.join(tmp, "bench-data.js")
            rc_write = ebd.main([out_path])
            self.assertEqual(rc_write, 0)
            self.assertEqual(ebd.main(["--check", out_path]), 0)

            with open(out_path, "a", encoding="utf-8") as fh:
                fh.write("// stale\n")
            self.assertEqual(ebd.main(["--check", out_path]), 1)
            with open(out_path, encoding="utf-8") as fh:
                self.assertTrue(fh.read().endswith("// stale\n"))

    def test_bench_charts_dynamic_ticks_coverage_and_no_pending_727(self):
        js_path = os.path.join(ROOT, "docs", "assets", "bench-charts.js")
        with open(js_path, encoding="utf-8") as fh:
            js = fh.read()
        self.assertNotIn("pending #727", js)
        self.assertIn("measuredTicksForOp", js)
        self.assertIn("stores measured", js)
        self.assertIn("not measured in this slice", js)

        css_path = os.path.join(ROOT, "docs", "assets", "bench-charts.css")
        with open(css_path, encoding="utf-8") as fh:
            css = fh.read()
        self.assertIn("awan-coverage-pill", css)

    def test_bench_charts_node_mock_dom_op_switching(self):
        candidates = []
        which_node = shutil.which("node")
        if which_node:
            candidates.append(which_node)
        local_app = os.environ.get("LOCALAPPDATA", "")
        if local_app:
            candidates.extend(sorted(glob.glob(os.path.join(local_app, "ms-playwright-go", "*", "node.exe"))))
        nvm_home = os.environ.get("NVM_HOME", "")
        if nvm_home:
            candidates.extend(sorted(glob.glob(os.path.join(nvm_home, "v*", "node.exe"))))
        node_bin = None
        for cand in candidates:
            if not cand or not os.path.isfile(cand):
                continue
            probe = subprocess.run([cand, "--version"], capture_output=True, text=True, check=False)
            if probe.returncode == 0:
                node_bin = cand
                break
        if not node_bin:
            self.skipTest("node executable not available")

        harness = r"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

const dataPath = process.argv[2];
const chartsPath = process.argv[3];

function parseAttrs(str) {
  const attrs = {};
  const re = /([a-zA-Z0-9_:-]+)(?:="([^"]*)")?/g;
  let m;
  while ((m = re.exec(str))) {
    attrs[m[1]] = m[2] !== undefined ? m[2] : "";
  }
  return attrs;
}

class MockElement {
  constructor(tag, attrs = {}) {
    this.tagName = tag.toUpperCase();
    this.attrs = Object.assign({}, attrs);
    this.children = [];
    this.parentNode = null;
    this._text = "";
    this.listeners = {};
    this.value = attrs.value !== undefined ? String(attrs.value) : "";
    this.style = {
      _props: {},
      setProperty(k, v) { this._props[k] = String(v); },
      getPropertyValue(k) { return this._props[k] || ""; },
    };
    const self = this;
    this.classList = {
      _set() {
        return new Set((self.attrs.class || "").split(/\s+/).filter(Boolean));
      },
      contains(c) { return this._set().has(c); },
      add(c) { const s = this._set(); s.add(c); self.attrs.class = Array.from(s).join(" "); },
      remove(c) { const s = this._set(); s.delete(c); self.attrs.class = Array.from(s).join(" "); },
      toggle(c, force) {
        const on = force !== undefined ? !!force : !this.contains(c);
        if (on) this.add(c); else this.remove(c);
        return on;
      },
    };
  }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "value") this.value = String(v);
  }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(evName, target = this) {
    let cur = target;
    while (cur) {
      const fns = cur.listeners[evName] || [];
      for (const fn of fns) fn.call(cur, { target });
      cur = cur.parentNode;
    }
  }
  get textContent() {
    if (this.children.length === 0) return this._text;
    return this._text + this.children.map((c) => c.textContent).join("");
  }
  set textContent(v) {
    this.children = [];
    this._text = String(v);
  }
  set innerHTML(html) {
    this._rawHtml = String(html);
    this.children = [];
    this._text = "";
    const stack = [this];
    const tokenRe = /<(\/?)([a-zA-Z0-9-]+)([^>]*)>|([^<]+)/g;
    const voidTags = new Set(["input", "br", "hr", "img", "meta", "link"]);
    let m;
    while ((m = tokenRe.exec(this._rawHtml))) {
      const top = stack[stack.length - 1];
      if (m[4]) {
        top._text += m[4];
        continue;
      }
      const isClose = m[1] === "/";
      const tag = m[2].toLowerCase();
      if (isClose) {
        if (stack.length > 1) stack.pop();
        continue;
      }
      const attrs = parseAttrs(m[3]);
      const el = new MockElement(tag, attrs);
      el.parentNode = top;
      top.children.push(el);
      if (!voidTags.has(tag) && !m[3].trim().endsWith("/")) {
        stack.push(el);
      }
    }
  }
  get innerHTML() { return this._rawHtml || ""; }
  matches(selector) {
    const parts = selector.match(/(\.[a-zA-Z0-9_-]+|\[[^\]]+\]|[a-zA-Z0-9-]+)/g) || [];
    for (const part of parts) {
      if (part.startsWith(".")) {
        if (!this.classList.contains(part.slice(1))) return false;
      } else if (part.startsWith("[")) {
        const inner = part.slice(1, -1);
        const eq = inner.indexOf("=");
        if (eq === -1) {
          if (this.getAttribute(inner) === null) return false;
        } else {
          const k = inner.slice(0, eq);
          const v = inner.slice(eq + 1).replace(/^"|"$/g, "");
          if (this.getAttribute(k) !== v) return false;
        }
      } else if (this.tagName !== part.toUpperCase()) {
        return false;
      }
    }
    return parts.length > 0;
  }
  querySelectorAll(selector) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (ch.matches(selector)) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
}

const container = new MockElement("div", { "data-awanfs-bench-explorer": "" });
const docEl = new MockElement("html", { class: "light" });
const document = {
  readyState: "complete",
  documentElement: docEl,
  querySelectorAll(sel) { return sel === "[data-awanfs-bench-explorer]" ? [container] : []; },
  addEventListener() {},
};
const window = {};
const ctx = vm.createContext({ window, document, MutationObserver: undefined, Number, Math, String, Object, Array, Set, isNaN, console });
vm.runInContext(fs.readFileSync(dataPath, "utf8"), ctx);
vm.runInContext(fs.readFileSync(chartsPath, "utf8"), ctx);

const ticksFor = (key) => container.querySelectorAll(`[data-slider-tick="${key}"]`).map((b) => b.textContent.trim());
assert.deepStrictEqual(ticksFor("size"), ["4KiB", "16KiB", "64KiB", "1MiB", "16MiB", "64MiB", "256MiB", "1GiB"]);
assert.deepStrictEqual(ticksFor("concurrency"), ["1", "8", "16", "32", "64", "256"]);
assert.deepStrictEqual(ticksFor("cores"), ["1", "2", "4"]);
assert.strictEqual(container.querySelector("[data-coverage-pill]").textContent.trim(), "7/7 stores measured");

// Select 4KiB and 1 core on PUT, then switch to Mixed: 4KiB and 1 core stay valid across 7-store #757 data
const putSize0 = container.querySelector('[data-slider-tick="size"][data-idx="0"]');
container.dispatch("click", putSize0);
const putCore0 = container.querySelector('[data-slider-tick="cores"][data-idx="0"]');
container.dispatch("click", putCore0);
assert.strictEqual(container.querySelector('[data-slider-badge="size"]').textContent.trim(), "4KiB");
assert.strictEqual(container.querySelector('[data-slider-badge="cores"]').textContent.trim(), "1");

const mixedBtn = container.querySelector('[data-ctrl="op"][data-val="Mixed"]');
container.dispatch("click", mixedBtn);
assert.deepStrictEqual(ticksFor("size"), ["4KiB", "16KiB", "64KiB", "1MiB", "16MiB"]);
assert.deepStrictEqual(ticksFor("concurrency"), ["1", "8", "16", "32", "64", "128"]);
assert.deepStrictEqual(ticksFor("cores"), ["1", "2", "4"]);
assert.strictEqual(container.querySelector('[data-slider-badge="size"]').textContent.trim(), "4KiB");
assert.strictEqual(container.querySelector('[data-slider-badge="cores"]').textContent.trim(), "1");
assert.strictEqual(container.querySelector('[data-coverage-pill]').textContent.trim(), "7/7 stores measured");
assert.ok(!container.innerHTML.includes("pending #727"));
assert.ok(container.querySelector(".awan-bench-provenance").innerHTML.includes("runs/47752830982"));
assert.ok(!container.querySelector(".awan-bench-provenance").innerHTML.includes("47752826217,47752830982"));

// Select c=32 on Mixed, then switch to Range GET: c=32 remains valid across all 7 stores
const mixedC32 = container.querySelector('[data-slider-tick="concurrency"][data-idx="3"]');
assert.strictEqual(mixedC32.textContent.trim(), "32");
container.dispatch("click", mixedC32);
const rangeBtn = container.querySelector('[data-ctrl="op"][data-val="Range GET"]');
container.dispatch("click", rangeBtn);
assert.deepStrictEqual(ticksFor("size"), ["4KiB", "16KiB", "64KiB", "1MiB", "16MiB"]);
assert.deepStrictEqual(ticksFor("concurrency"), ["1", "8", "16", "32", "64"]);
assert.deepStrictEqual(ticksFor("cores"), ["1", "2", "4"]);
assert.strictEqual(container.querySelector('[data-slider-badge="concurrency"]').textContent.trim(), "32");
assert.strictEqual(container.querySelector('[data-coverage-pill]').textContent.trim(), "7/7 stores measured");
assert.ok(container.querySelector(".awan-bench-provenance").innerHTML.includes("runs/47752830982"));
assert.ok(!container.innerHTML.includes("pending #727"));
"""
        with tempfile.TemporaryDirectory() as tmp:
            harness_path = os.path.join(tmp, "test_charts_dom.js")
            with open(harness_path, "w", encoding="utf-8") as fh:
                fh.write(harness)
            res = subprocess.run(
                [
                    node_bin,
                    harness_path,
                    os.path.join(ROOT, "docs", "assets", "bench-data.js"),
                    os.path.join(ROOT, "docs", "assets", "bench-charts.js"),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(res.returncode, 0, f"Node mock DOM test failed:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")



if __name__ == "__main__":
    unittest.main()
