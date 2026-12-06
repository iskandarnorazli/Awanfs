"""Unit tests for benchmarks/dx_first_object.py (#673)."""

import hashlib
import json
import os
import sys
import tempfile
import unittest
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dx_first_object as dx  # noqa: E402


FIXTURE_QUICKSTART_MD = """# Example Store Quickstart

Start the server:

```bash
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./awanfs --port 9000 --data-dir ./s3-data
```

Verify with AWS CLI:

```bash
curl -sf http://127.0.0.1:9000/_awanfs/health/ready
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out
```
"""


class TimingAndStatsTests(unittest.TestCase):
    def test_compute_ttfo_stats_five_runs(self):
        median_s, p95_s = dx.compute_ttfo_stats([1.50, 1.10, 1.30, 1.90, 1.20])
        self.assertAlmostEqual(median_s, 1.30, places=6)
        self.assertAlmostEqual(p95_s, 1.90, places=6)

    def test_compute_ttfo_stats_single_run(self):
        median_s, p95_s = dx.compute_ttfo_stats([0.42])
        self.assertAlmostEqual(median_s, 0.42, places=6)
        self.assertAlmostEqual(p95_s, 0.42, places=6)

    def test_compute_ttfo_stats_empty_raises(self):
        with self.assertRaises(ValueError):
            dx.compute_ttfo_stats([])


class ErrorCountingTests(unittest.TestCase):
    def test_zero_errors_when_all_commands_succeed(self):
        results = [
            dx.CommandResult("start", 0, "", "", http_status=None),
            dx.CommandResult("health", 0, "ok", "", http_status=200),
            dx.CommandResult("mb", 0, "", "", http_status=200),
            dx.CommandResult("put", 0, "", "", http_status=200),
            dx.CommandResult("get", 0, "", "", http_status=200),
        ]
        self.assertEqual(dx.count_errors_before_success(results), 0)

    def test_counts_nonzero_exits_and_non_2xx_before_success(self):
        results = [
            dx.CommandResult("health", 22, "", "Connection refused", http_status=None),
            dx.CommandResult("mb", 1, "", "An error occurred (403)", http_status=403),
            dx.CommandResult("mb", 0, "", "", http_status=200),
            dx.CommandResult("put", 0, "", "", http_status=200),
            dx.CommandResult("get", 0, "", "", http_status=200),
            dx.CommandResult("cleanup", 1, "", "ignored after success", http_status=500),
        ]
        self.assertEqual(dx.count_errors_before_success(results, success_index=4), 2)


class ByteVerificationTests(unittest.TestCase):
    def test_exact_1kib_match(self):
        payload = b"a" * 1024
        ok, detail = dx.verify_object_bytes(payload, bytes(payload))
        self.assertTrue(ok, detail)

    def test_byte_mismatch_fails(self):
        payload = b"a" * 1024
        tampered = b"b" + payload[1:]
        ok, detail = dx.verify_object_bytes(payload, tampered)
        self.assertFalse(ok)
        self.assertIn("mismatch", detail.lower())

    def test_wrong_length_fails(self):
        ok, detail = dx.verify_object_bytes(b"a" * 1024, b"a" * 512)
        self.assertFalse(ok)
        self.assertIn("1024", detail)


class DocsCopyCheckTests(unittest.TestCase):
    def test_extract_and_match_verbatim(self):
        cmds = dx.extract_fenced_commands(FIXTURE_QUICKSTART_MD)
        self.assertEqual(len(cmds), 5)
        copied, diff = dx.check_copied_from_docs_against_fixture(FIXTURE_QUICKSTART_MD, cmds)
        self.assertEqual(copied, "yes")
        self.assertEqual(diff, "")

    def test_detects_modified_or_extra_command_with_diff(self):
        cmds = dx.extract_fenced_commands(FIXTURE_QUICKSTART_MD)
        modified = list(cmds)
        modified[0] = modified[0].replace("--port 9000", "--port 9099")
        copied, diff = dx.check_copied_from_docs_against_fixture(FIXTURE_QUICKSTART_MD, modified)
        self.assertEqual(copied, "no")
        self.assertIn("-AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./awanfs --port 9000 --data-dir ./s3-data", diff)
        self.assertIn("+AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./awanfs --port 9099 --data-dir ./s3-data", diff)


class FakeReleaseServerTests(unittest.TestCase):
    def test_serves_asset_and_sha256_and_counts_bytes(self):
        payload = b"fake-awanfs-binary-bytes"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            dl = os.path.join(tmp, "latest", "download")
            os.makedirs(dl)
            asset_name = "awanfs-x86_64-unknown-linux-musl"
            with open(os.path.join(dl, asset_name), "wb") as f:
                f.write(payload)
            with open(os.path.join(dl, f"{asset_name}.sha256"), "w", encoding="utf-8") as f:
                f.write(f"{digest}  {asset_name}\n")

            with dx.FakeReleaseServer(tmp) as srv:
                with urllib.request.urlopen(f"{srv.base_url}/latest/download/{asset_name}") as r:
                    self.assertEqual(r.status, 200)
                    self.assertEqual(r.read(), payload)
                with urllib.request.urlopen(f"{srv.base_url}/latest/download/{asset_name}.sha256") as r:
                    self.assertEqual(r.status, 200)
                    self.assertIn(digest, r.read().decode("utf-8"))
                self.assertGreater(srv.bytes_served, len(payload))


class HypothesisAndMarkdownTests(unittest.TestCase):
    def _cell(
        self,
        platform: str,
        store: str,
        install_path: str,
        *,
        status: str = "measured",
        commands: int = 4,
        errors: int = 0,
        copied: str = "yes",
        diff: str = "",
        median_s: float = 1.0,
        p95_s: float = 1.2,
    ) -> dx.CellResult:
        return dx.CellResult(
            platform=platform,
            store=store,
            install_path=install_path,
            runs=5 if status == "measured" else 0,
            ttfo_samples_s=[median_s] * 5 if status == "measured" else [],
            median_s=median_s if status == "measured" else None,
            p95_s=p95_s if status == "measured" else None,
            command_count=commands if status == "measured" else None,
            errors_before_success=errors if status == "measured" else None,
            download_bytes=1024 if status == "measured" else None,
            copied_from_docs=copied if status == "measured" else "n/a",
            docs_diff=diff,
            docs_url="https://example.invalid/docs",
            access_date="2026-12-06",
            status=status,
            notes="",
        )

    def test_hypotheses_accept_and_reject_from_rows(self):
        cells = [
            self._cell("linux", "AwanFS", "release-binary", commands=4),
            self._cell("linux", "Garage", "release-binary", commands=10),
            self._cell("linux", "RustFS", "release-binary", commands=4),  # ties AwanFS -> rejects H1
            self._cell("linux", "SeaweedFS", "release-binary", commands=3),
            self._cell("linux", "AwanFS", "container", errors=0),
            self._cell("windows", "AwanFS", "container", status="not measured: no Linux Docker runtime"),
            self._cell("windows", "AwanFS", "release-binary", copied="no", diff="-export\n+$env:", errors=0),
        ]
        verdicts = {v.hypothesis: v for v in dx.evaluate_hypotheses(cells)}
        self.assertEqual(verdicts["H1"].verdict, "REJECTED")
        self.assertIn("RustFS", verdicts["H1"].evidence)
        self.assertEqual(verdicts["H2"].verdict, "REJECTED")
        self.assertIn("not measured", verdicts["H2"].evidence)
        self.assertEqual(verdicts["H3"].verdict, "REJECTED")
        self.assertIn("copied_from_docs=no", verdicts["H3"].evidence)

    def test_hypotheses_all_accepted_when_conditions_hold(self):
        cells = [
            self._cell("linux", "AwanFS", "release-binary", commands=3),
            self._cell("linux", "Garage", "release-binary", commands=10),
            self._cell("linux", "RustFS", "release-binary", commands=4),
            self._cell("linux", "SeaweedFS", "release-binary", commands=4),
            self._cell("linux", "AwanFS", "container", errors=0),
            self._cell("windows", "AwanFS", "container", errors=0),
            self._cell("windows", "AwanFS", "release-binary", copied="yes", errors=0),
        ]
        verdicts = {v.hypothesis: v for v in dx.evaluate_hypotheses(cells)}
        self.assertEqual(verdicts["H1"].verdict, "ACCEPTED")
        self.assertEqual(verdicts["H2"].verdict, "ACCEPTED")
        self.assertEqual(verdicts["H3"].verdict, "ACCEPTED")

    def test_render_markdown_and_combine_cli(self):
        cells = [
            self._cell("linux", "AwanFS", "release-binary", commands=4, median_s=0.85, p95_s=0.95),
            self._cell("windows", "Garage", "release-binary", status="not measured: Linux binaries only"),
        ]
        verdicts = dx.evaluate_hypotheses(cells)
        md = dx.render_markdown(
            "python benchmarks/dx_first_object.py --output out.md",
            cells,
            verdicts,
            ["linux: ubuntu-latest"],
        )
        self.assertTrue(md.startswith("Command: `python benchmarks/dx_first_object.py --output out.md`"))
        self.assertIn("0.85", md)
        self.assertIn("not measured: Linux binaries only", md)
        self.assertIn("## Hypothesis Verdicts", md)
        self.assertIn("H1", md)
        self.assertIn("H2", md)
        self.assertIn("H3", md)
        self.assertIn("https://example.invalid/docs", md)

        with tempfile.TemporaryDirectory() as tmp:
            jpath = os.path.join(tmp, "linux.json")
            out_md = os.path.join(tmp, "report.md")
            with open(jpath, "w", encoding="utf-8") as fh:
                json.dump(dx.serialize_report("cmd1", cells, ["linux: test"]), fh)
            rc = dx.main(["--combine", "--input-json", jpath, "--output", out_md])
            self.assertEqual(rc, 0)
            with open(out_md, encoding="utf-8") as fh:
                combined = fh.read()
            self.assertIn("not measured: Linux binaries only", combined)
            self.assertIn("## Hypothesis Verdicts", combined)

    def test_render_markdown_normalizes_multiline_status(self):
        cell = self._cell("windows", "AwanFS", "install-script", status="not measured: line1\nline2\n| col")
        md = dx.render_markdown("cmd", [cell], dx.evaluate_hypotheses([cell]), ["windows: test"])
        rows = [ln for ln in md.splitlines() if ln.startswith("| windows |")]
        self.assertEqual(len(rows), 1)
        self.assertIn("not measured: line1 line2 \\| col", rows[0])


class WindowsPowershellAndGarageContainerTests(unittest.TestCase):
    def test_powershell_subprocess_env_strips_psmodulepath_for_winps(self):
        base = {
            "PSModulePath": r"C:\Program Files\PowerShell\7\Modules;C:\Windows\System32",
            "AWANFS_INSTALL_BASE_URL": "http://127.0.0.1:9999",
        }
        cleaned = dx.powershell_subprocess_env("powershell.exe", base)
        self.assertNotIn("PSModulePath", cleaned)
        self.assertEqual(cleaned["AWANFS_INSTALL_BASE_URL"], "http://127.0.0.1:9999")

        kept = dx.powershell_subprocess_env(r"C:\Program Files\PowerShell\7\pwsh.EXE", base)
        self.assertIn("PSModulePath", kept)

    def test_wait_for_garage_container_ready_retries_until_node_id(self):
        calls = []

        def fake_runner(argv, **kwargs):
            calls.append(list(argv))
            if argv[1:4] == ["exec", "garage-container", "/garage"]:
                if len(calls) < 3:
                    return dx.CommandResult(" ".join(argv), 1, "", "connection refused")
                return dx.CommandResult(" ".join(argv), 0, "==== HEALTHY NODES ====\nID  Hostname\n0123456789abcdef  garage\n", "")
            if argv[1:3] == ["inspect", "-f"]:
                return dx.CommandResult(" ".join(argv), 0, "true\n", "")
            return dx.CommandResult(" ".join(argv), 0, "", "")

        st_res, node_id, err = dx.wait_for_garage_container_ready(
            "docker",
            "garage-container",
            timeout=5.0,
            poll_interval=0.0,
            runner=fake_runner,
        )
        self.assertEqual(err, "")
        self.assertEqual(node_id, "0123456789abcdef")
        self.assertEqual(st_res.returncode, 0)
        self.assertGreaterEqual(len(calls), 3)

    def test_wait_for_garage_container_ready_reports_logs_when_exited(self):
        def fake_runner(argv, **kwargs):
            if argv[1:4] == ["exec", "garage-container", "/garage"]:
                return dx.CommandResult(" ".join(argv), 1, "", "container is not running")
            if argv[1:3] == ["inspect", "-f"]:
                return dx.CommandResult(" ".join(argv), 0, "false\n", "")
            if argv[1:3] == ["logs", "--tail"]:
                return dx.CommandResult(" ".join(argv), 0, "fatal: bad config\n", "")
            return dx.CommandResult(" ".join(argv), 0, "", "")

        _, node_id, err = dx.wait_for_garage_container_ready(
            "docker",
            "garage-container",
            timeout=2.0,
            poll_interval=0.0,
            runner=fake_runner,
        )
        self.assertEqual(node_id, "")
        self.assertIn("exited", err)
        self.assertIn("fatal: bad config", err)


if __name__ == "__main__":
    unittest.main()
