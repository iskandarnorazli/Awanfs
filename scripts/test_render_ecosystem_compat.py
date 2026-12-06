"""Tests for scripts/render_ecosystem_compat.py (#731).

    python3 scripts/test_render_ecosystem_compat.py
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import render_ecosystem_compat as r  # noqa: E402

CONNECTORS = (
    "duckdb",
    "polars",
    "pyarrow-s3fs",
    "opendal",
    "object-store",
    "restic",
    "litestream",
    "s5cmd",
    "django-storages",
)


def make_all_pass_records(skip_connectors=(), fail_connector=None, flags_override=None):
    records = []
    for idx, c in enumerate(CONNECTORS, 1):
        if c in skip_connectors:
            continue
        ver = f"{c}-1.0.0"
        flags = (flags_override or {}).get(c, f"path_style=true, use_ssl=false ({c})")
        elapsed = round(0.15 * idx, 2)
        if fail_connector and fail_connector[0] == c:
            records.append({
                "connector": c,
                "version": ver,
                "ok": False,
                "elapsed_s": elapsed,
                "non_default_flags": flags,
                "error": fail_connector[1],
            })
        else:
            records.append({
                "connector": c,
                "version": ver,
                "ok": True,
                "elapsed_s": elapsed,
                "non_default_flags": flags,
                "error": None,
            })
    return records


class RenderEcosystemCompatTests(unittest.TestCase):
    def test_all_pass(self):
        records = make_all_pass_records()
        md = r.render(records, run_id="88001122", date="2026-12-06")
        self.assertIn("88001122", md)
        self.assertIn("2026-12-06", md)
        self.assertIn("9 connectors: 9 passed, 0 failed, 0 not run", md)
        for idx, c in enumerate(CONNECTORS, 1):
            self.assertIn(f"| {c} |", md)
            self.assertIn(f"{c}-1.0.0", md)
            self.assertIn(f"{round(0.15 * idx, 2):.2f}s", md)
            self.assertIn(f"path_style=true, use_ssl=false ({c})", md)
        matrix = md.split("## Compatibility matrix", 1)[1]
        self.assertEqual(matrix.count("| pass |"), len(CONNECTORS))
        self.assertNotIn("not run", matrix)
        self.assertNotIn("\u2014", md)

    def test_failure_with_error_and_issue_link(self):
        err = "403 Forbidden: signature mismatch on range GET"
        issue_url = "https://github.com/iskandarnorazli/Awanfs/issues/999"
        records = make_all_pass_records(fail_connector=("litestream", err))
        md = r.render(
            records,
            run_id="88001123",
            date="2026-12-06",
            known_failures={"litestream": issue_url},
        )
        self.assertIn("9 connectors: 8 passed, 1 failed, 0 not run", md)
        litestream_row = next(
            line for line in md.splitlines() if line.startswith("| litestream |")
        )
        self.assertIn("| FAIL |", litestream_row)
        self.assertIn("## Errors", md)
        err_section = md.split("## Errors", 1)[1]
        self.assertIn("litestream", err_section)
        self.assertIn(issue_url, err_section)
        self.assertIn(err, err_section)

        # Without known_failures entry, issue column renders '-' (no em-dash).
        md_unlinked = r.render(records, run_id="88001123", date="2026-12-06")
        err_unlinked = md_unlinked.split("## Errors", 1)[1]
        self.assertIn("| litestream | - |", err_unlinked)
        self.assertNotIn("\u2014", md_unlinked)

    def test_missing_connector_shown_as_not_run(self):
        records = make_all_pass_records(skip_connectors=("restic",))
        md = r.render(records, run_id="88001124", date="2026-12-06")
        self.assertIn("9 connectors: 8 passed, 0 failed, 1 not run", md)
        restic_row = next(
            line for line in md.splitlines() if line.startswith("| restic |")
        )
        self.assertIn("| not run |", restic_row)
        self.assertIn("| not run | not run |", restic_row)

    def test_dx_config_friction_notes_and_elapsed_variants(self):
        records = make_all_pass_records(
            flags_override={
                "duckdb": ["s3_url_style='path'", "s3_use_ssl=false"],
                "s5cmd": "",
            }
        )
        # Also verify elapsed_s=None renders cleanly
        for rec in records:
            if rec["connector"] == "s5cmd":
                rec["elapsed_s"] = None
        md = r.render(records, run_id="88001125", date="2026-12-06")
        duck_row = next(line for line in md.splitlines() if line.startswith("| duckdb |"))
        self.assertIn("s3_url_style='path'; s3_use_ssl=false", duck_row)
        s5_row = next(line for line in md.splitlines() if line.startswith("| s5cmd |"))
        self.assertIn("| - | none |", s5_row)

    def test_diff_ignores_run_id_date_and_elapsed_jitter(self):
        r1 = make_all_pass_records()
        r2 = make_all_pass_records()
        r2[0]["elapsed_s"] = 9.99  # timing jitter only
        md1 = r.render(r1, run_id="100", date="2026-12-05")
        md2 = r.render(r2, run_id="200", date="2026-12-06")
        self.assertFalse(r.pages_differ(md1, md2))

        r3 = make_all_pass_records(fail_connector=("polars", "boom"))
        md3 = r.render(r3, run_id="200", date="2026-12-06")
        self.assertTrue(r.pages_differ(md1, md3))

        r4 = make_all_pass_records(flags_override={"duckdb": "s3_url_style='vhost'"})
        md4 = r.render(r4, run_id="200", date="2026-12-06")
        self.assertTrue(r.pages_differ(md1, md4))

    def test_unrecorded_failures_gate(self):
        records = make_all_pass_records(fail_connector=("opendal", "500 error"))
        self.assertEqual(len(r.unrecorded_failures(records)), 1)
        self.assertEqual(
            len(r.unrecorded_failures(records, known_failures={"opendal"})),
            0,
        )
        missing = make_all_pass_records(skip_connectors=("object-store",))
        self.assertEqual(len(r.unrecorded_failures(missing)), 1)

    def test_cli_output_diff_and_check_failures(self):
        script = Path(__file__).resolve().parent / "render_ecosystem_compat.py"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            inp = tmp_path / "results.jsonl"
            out = tmp_path / "ecosystem.md"
            out2 = tmp_path / "ecosystem2.md"
            gh_out = tmp_path / "github_output.txt"
            known = tmp_path / "known_failures.json"

            records = make_all_pass_records()
            inp.write_text(
                "\n".join(json.dumps(rec) for rec in records) + "\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    str(script),
                    str(inp),
                    "--output",
                    str(out),
                    "--run-id",
                    "555",
                    "--date",
                    "2026-12-06",
                    "--check-failures",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            text = out.read_text(encoding="utf-8")
            self.assertIn("555", text)
            self.assertIn("9 connectors: 9 passed, 0 failed, 0 not run", text)

            # Second run with only run_id/date/elapsed changed -> --diff reports changed=false
            records[0]["elapsed_s"] = 4.56
            inp2 = tmp_path / "results2.jsonl"
            inp2.write_text(
                "\n".join(json.dumps(rec) for rec in records) + "\n",
                encoding="utf-8",
            )
            subprocess.run(
                [
                    sys.executable,
                    str(script),
                    str(inp2),
                    "--output",
                    str(out2),
                    "--run-id",
                    "556",
                    "--date",
                    "2026-12-07",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            diff_proc = subprocess.run(
                [
                    sys.executable,
                    str(script),
                    "--diff",
                    str(out),
                    str(out2),
                    "--github-output",
                    str(gh_out),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(diff_proc.returncode, 0, diff_proc.stderr)
            self.assertIn("changed=false", diff_proc.stdout)
            self.assertIn("changed=false", gh_out.read_text(encoding="utf-8"))

            # Failure without known_failures -> --check-failures exits 1
            fail_records = make_all_pass_records(fail_connector=("s5cmd", "sync failed"))
            fail_inp = tmp_path / "fail.jsonl"
            fail_inp.write_text(
                "\n".join(json.dumps(rec) for rec in fail_records) + "\n",
                encoding="utf-8",
            )
            fail_proc = subprocess.run(
                [
                    sys.executable,
                    str(script),
                    str(fail_inp),
                    "--output",
                    str(out2),
                    "--check-failures",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(fail_proc.returncode, 1)

            # With known_failures -> --check-failures exits 0
            known.write_text(
                json.dumps(
                    {
                        "entries": [
                            {
                                "connector": "s5cmd",
                                "issue": "https://github.com/iskandarnorazli/Awanfs/issues/999",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            known_proc = subprocess.run(
                [
                    sys.executable,
                    str(script),
                    str(fail_inp),
                    "--output",
                    str(out2),
                    "--known-failures",
                    str(known),
                    "--check-failures",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(known_proc.returncode, 0, known_proc.stderr)


if __name__ == "__main__":
    unittest.main()
