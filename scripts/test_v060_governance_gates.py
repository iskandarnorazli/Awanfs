#!/usr/bin/env python3
"""Bidirectional positive + negative controls for the vendored v0.6.0 governance gates."""
from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VENDOR = ROOT / "scripts" / "vendor"


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )


class TestV060GovernanceGates(unittest.TestCase):
    def test_verify_model_drift_positive_and_negative_controls(self) -> None:
        script = str(VENDOR / "verify_model_drift.py")
        manifest = ROOT / "verification" / "tla" / "modelled-code.json"
        res = _run(script, "--root", str(ROOT), "--manifest", str(manifest), "--json")
        self.assertEqual(res.returncode, 0, f"expected PASS: {res.stdout}\n{res.stderr}")
        payload = json.loads(res.stdout)
        self.assertEqual(payload["status"], "PASS")
        self.assertGreaterEqual(payload["checked_symbols"], 50)

        # Negative control 1: stale hash triggers exact AUDIT-E-DRIFT-STALE
        with tempfile.TemporaryDirectory() as td:
            bad = json.loads(manifest.read_text(encoding="utf-8"))
            first_file = next(iter(bad["files"]))
            first_sym = next(iter(bad["files"][first_file]))
            bad["files"][first_file][first_sym]["sha256"] = "0" * 64
            bad_path = Path(td) / "modelled-code.json"
            bad_path.write_text(json.dumps(bad, indent=2), encoding="utf-8")
            neg = _run(
                script,
                "--root",
                str(ROOT),
                "--manifest",
                str(bad_path),
                "--model-dir",
                str(manifest.parent),
                "--json",
            )
            self.assertNotEqual(neg.returncode, 0)
            neg_data = json.loads(neg.stderr)
            codes = {p["code"] for p in neg_data["problems"]}
            self.assertIn("AUDIT-E-DRIFT-STALE", codes)

        # Negative control 2: dropping an unmodelled helper triggers exact AUDIT-E-DRIFT-ORPHAN
        with tempfile.TemporaryDirectory() as td:
            orphan = json.loads(manifest.read_text(encoding="utf-8"))
            first_helper = next(iter(orphan["unmodelled_helpers"]))
            del orphan["unmodelled_helpers"][first_helper]
            orphan_path = Path(td) / "modelled-code.json"
            orphan_path.write_text(json.dumps(orphan, indent=2), encoding="utf-8")
            neg = _run(
                script,
                "--root",
                str(ROOT),
                "--manifest",
                str(orphan_path),
                "--model-dir",
                str(manifest.parent),
                "--json",
            )
            self.assertNotEqual(neg.returncode, 0)
            neg_data = json.loads(neg.stderr)
            codes = {p["code"] for p in neg_data["problems"]}
            self.assertIn("AUDIT-E-DRIFT-ORPHAN", codes)

    def test_verify_layers_positive_and_negative_controls(self) -> None:
        script = str(VENDOR / "verify_layers.py")
        cfg = ROOT / "layers.json"
        res = _run(script, "--root", str(ROOT), "--config", str(cfg), "--json")
        self.assertEqual(res.returncode, 0, f"expected PASS: {res.stdout}\n{res.stderr}")
        payload = json.loads(res.stdout)
        self.assertEqual(payload["status"], "PASS")
        self.assertEqual(payload["violations"], [])

        # Negative control: synthetic forbidden kernel -> http_s3_router import fails COOP-E-LAYER-BOUNDARY
        with tempfile.TemporaryDirectory() as td:
            tmp_root = Path(td)
            (tmp_root / "server" / "src").mkdir(parents=True)
            (tmp_root / "server" / "src" / "clock.rs").write_text(
                "use crate::s3_api::S3ServiceState;\n", encoding="utf-8"
            )
            (tmp_root / "server" / "src" / "s3_api.rs").write_text(
                "pub struct S3ServiceState;\n", encoding="utf-8"
            )
            neg = _run(script, "--root", str(tmp_root), "--config", str(cfg), "--json")
            self.assertNotEqual(neg.returncode, 0)
            neg_data = json.loads(neg.stderr)
            codes = {v["code"] for v in neg_data["violations"]}
            self.assertIn("COOP-E-LAYER-BOUNDARY", codes)

    def test_verify_parity_vectors_positive_and_negative_controls(self) -> None:
        script = str(VENDOR / "verify_coop_gates.py")
        vec_dir = ROOT / "contracts" / "client-parity"
        res = _run(
            script,
            "verify-parity-vectors",
            "--vectors-dir",
            str(vec_dir),
            "--sdks",
            "rust,ts,go,python",
            "--require-resumable",
        )
        self.assertEqual(res.returncode, 0, f"expected PASS: {res.stdout}\n{res.stderr}")
        payload = json.loads(res.stdout)
        self.assertEqual(payload["status"], "PASS")
        self.assertGreaterEqual(payload["operations_verified"], 30)
        self.assertGreaterEqual(payload["error_mapping_cases"], 20)
        self.assertGreaterEqual(payload["output_resume_scenarios"], 4)

        # Negative control: corrupted byte offset fails COOP-E-PARITY-RESUME
        with tempfile.TemporaryDirectory() as td:
            tmp_vec = Path(td) / "parity"
            shutil.copytree(vec_dir, tmp_vec)
            resume_path = tmp_vec / "output_resume.json"
            scenarios = json.loads(resume_path.read_text(encoding="utf-8"))
            scenarios[0]["want"]["offsets"][1][0] += 1
            resume_path.write_text(json.dumps(scenarios, indent=2), encoding="utf-8")
            neg = _run(
                script,
                "verify-parity-vectors",
                "--vectors-dir",
                str(tmp_vec),
                "--sdks",
                "rust,ts,go,python",
                "--require-resumable",
            )
            self.assertNotEqual(neg.returncode, 0)
            neg_data = json.loads(neg.stderr)
            self.assertEqual(neg_data["code"], "COOP-E-PARITY-RESUME")


if __name__ == "__main__":
    unittest.main()
