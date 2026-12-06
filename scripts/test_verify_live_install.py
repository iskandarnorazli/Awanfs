"""Unit tests for scripts/verify_live_install.py (#730)."""

import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import verify_live_install as vli  # noqa: E402


class CliAndJsonParsingTests(unittest.TestCase):
    def test_parse_args_defaults(self):
        args = vli.parse_args([])
        self.assertEqual(args.channels, ["crates-io", "install-script", "package", "ghcr"])
        self.assertEqual(args.repo, "iskandarnorazli/Awanfs")
        self.assertEqual(args.crate_name, "awanfs")
        self.assertEqual(args.image, "ghcr.io/iskandarnorazli/awanfs:latest")
        self.assertFalse(args.require_published)
        self.assertFalse(args.allow_mock_release)
        self.assertFalse(args.tamper_checksum)
        self.assertIsNone(args.broken_url)

    def test_parse_args_custom_flags(self):
        args = vli.parse_args([
            "--channels", "crates-io,install-script",
            "--require-published",
            "--allow-mock-release",
            "--mock",
            "--awanfs-bin", "/tmp/awanfs",
            "--output", "/tmp/report.md",
            "--json-out", "/tmp/report.json",
            "--tamper-checksum",
            "--broken-url", "http://127.0.0.1:9/missing",
        ])
        self.assertEqual(args.channels, ["crates-io", "install-script"])
        self.assertTrue(args.require_published)
        self.assertTrue(args.allow_mock_release)
        self.assertTrue(args.mock)
        self.assertEqual(args.awanfs_bin, "/tmp/awanfs")
        self.assertEqual(args.output, "/tmp/report.md")
        self.assertEqual(args.json_out, "/tmp/report.json")
        self.assertTrue(args.tamper_checksum)
        self.assertEqual(args.broken_url, "http://127.0.0.1:9/missing")

    def test_parse_args_rejects_unknown_channel(self):
        with self.assertRaises(SystemExit):
            vli.parse_args(["--channels", "crates-io,unknown-channel"])

    def test_parse_crates_io_response(self):
        payload = {
            "crate": {"id": "awanfs", "max_version": "0.1.0", "max_stable_version": "0.1.0"},
            "versions": [
                {"num": "0.1.0", "crate_size": 412345, "dl_path": "/api/v1/crates/awanfs/0.1.0/download"},
            ],
        }
        info = vli.parse_crates_io_response(payload)
        self.assertEqual(info["version"], "0.1.0")
        self.assertEqual(info["crate_size"], 412345)
        self.assertEqual(info["dl_path"], "/api/v1/crates/awanfs/0.1.0/download")

    def test_parse_crates_io_response_missing_version_raises(self):
        with self.assertRaises(vli.VerificationError):
            vli.parse_crates_io_response({"crate": {}, "versions": []})

    def test_parse_github_release_response(self):
        payload = {
            "tag_name": "v0.1.0",
            "assets": [
                {
                    "name": "awanfs-x86_64-unknown-linux-musl",
                    "browser_download_url": "https://example.invalid/awanfs-x86_64-unknown-linux-musl",
                    "size": 5242880,
                },
                {
                    "name": "awanfs-x86_64-unknown-linux-musl.sha256",
                    "browser_download_url": "https://example.invalid/awanfs-x86_64-unknown-linux-musl.sha256",
                    "size": 96,
                },
                {
                    "name": "awanfs_0.1.0_amd64.deb",
                    "browser_download_url": "https://example.invalid/awanfs_0.1.0_amd64.deb",
                    "size": 5300000,
                },
            ],
        }
        rel = vli.parse_github_release_response(payload)
        self.assertEqual(rel["tag_name"], "v0.1.0")
        self.assertEqual(rel["version"], "0.1.0")
        self.assertIn("awanfs-x86_64-unknown-linux-musl", rel["assets"])
        self.assertEqual(rel["assets"]["awanfs_0.1.0_amd64.deb"]["size"], 5300000)

    def test_parse_sha256_file_text(self):
        digest = "A" * 64
        self.assertEqual(vli.parse_sha256_text(f"{digest}  awanfs\n"), "a" * 64)
        self.assertEqual(vli.parse_sha256_text(f"{'b' * 64}\n"), "b" * 64)
        with self.assertRaises(vli.VerificationError):
            vli.parse_sha256_text("not-a-sha256")

    def test_parse_awanfs_version_line(self):
        self.assertEqual(
            vli.parse_awanfs_version_line("awanfs 0.1.0 (abc123def456, format 3, x86_64-unknown-linux-gnu)"),
            "0.1.0",
        )
        with self.assertRaises(vli.VerificationError):
            vli.parse_awanfs_version_line("unexpected output")

    def test_parse_status_json(self):
        raw = json.dumps({"live": True, "ready": True, "version": "0.1.0", "format": 3})
        parsed = vli.parse_status_json(raw)
        self.assertTrue(parsed["ready"])
        with self.assertRaises(vli.VerificationError):
            vli.parse_status_json(json.dumps({"live": True, "ready": False, "reason": "warming up"}))
        with self.assertRaises(vli.VerificationError):
            vli.parse_status_json("{not-json")


class TimingErrorsAndDownloadAccountingTests(unittest.TestCase):
    def test_count_errors_before_success_zero_when_clean(self):
        results = [
            vli.CommandResult("install", 0, "", "", http_status=None),
            vli.CommandResult("version", 0, "awanfs 0.1.0", "", http_status=None),
            vli.CommandResult("health", 0, "ok", "", http_status=200),
            vli.CommandResult("status", 0, "{}", "", http_status=200),
            vli.CommandResult("put", 0, "", "", http_status=200),
            vli.CommandResult("get", 0, "", "", http_status=200),
        ]
        self.assertEqual(vli.count_errors_before_success(results), 0)

    def test_count_errors_before_success_counts_non_zero_and_non_2xx(self):
        results = [
            vli.CommandResult("health", 22, "", "Connection refused", http_status=None),
            vli.CommandResult("put", 1, "", "HTTP 503", http_status=503),
            vli.CommandResult("put", 0, "", "", http_status=200),
            vli.CommandResult("get", 0, "", "", http_status=200),
            vli.CommandResult("cleanup", 1, "", "post-success ignored", http_status=500),
        ]
        self.assertEqual(vli.count_errors_before_success(results, success_index=3), 2)

    def test_account_download_bytes_from_fake_release_server(self):
        payload = b"awanfs-binary-contents-" * 10
        digest = hashlib.sha256(payload).hexdigest()
        sha_text = f"{digest}  awanfs-x86_64-unknown-linux-musl\n".encode("utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            dl = os.path.join(tmp, "latest", "download")
            os.makedirs(dl)
            asset = "awanfs-x86_64-unknown-linux-musl"
            with open(os.path.join(dl, asset), "wb") as fh:
                fh.write(payload)
            with open(os.path.join(dl, f"{asset}.sha256"), "wb") as fh:
                fh.write(sha_text)
            with vli.FakeReleaseServer(tmp) as srv:
                import urllib.request

                with urllib.request.urlopen(f"{srv.base_url}/latest/download/{asset}") as r:
                    got_bin = r.read()
                with urllib.request.urlopen(f"{srv.base_url}/latest/download/{asset}.sha256") as r:
                    got_sha = r.read()
                self.assertEqual(got_bin, payload)
                self.assertEqual(got_sha, sha_text)
                self.assertEqual(srv.bytes_served, len(payload) + len(sha_text))

    def test_verify_object_bytes_1kib(self):
        payload = b"x" * 1024
        ok, detail = vli.verify_object_bytes(payload, bytes(payload))
        self.assertTrue(ok, detail)

        bad_len_ok, bad_len_detail = vli.verify_object_bytes(payload, b"x" * 1023)
        self.assertFalse(bad_len_ok)
        self.assertIn("1024", bad_len_detail)

        tampered = b"y" + payload[1:]
        bad_bytes_ok, bad_bytes_detail = vli.verify_object_bytes(payload, tampered)
        self.assertFalse(bad_bytes_ok)
        self.assertIn("mismatch", bad_bytes_detail.lower())


class ChecksumAndHttpFailureTests(unittest.TestCase):
    def test_verify_sha256_bytes_accepts_match_and_rejects_tamper(self):
        data = b"clean release binary bytes"
        want = hashlib.sha256(data).hexdigest()
        self.assertEqual(vli.verify_sha256_bytes(data, want, "awanfs"), want)

        tampered = b"clean release binary byteX"
        with self.assertRaises(vli.VerificationError) as ctx:
            vli.verify_sha256_bytes(tampered, want, "awanfs")
        self.assertIn("checksum mismatch", str(ctx.exception).lower())

    def test_http_404_crates_io_unmeasured_by_default_and_fails_when_required(self):
        with urllib.error.HTTPError(
            "https://crates.io/api/v1/crates/awanfs",
            404,
            "Not Found",
            hdrs={},
            fp=io.BytesIO(b'{"errors":[{"detail":"Not Found"}]}'),
        ) as err_404:
            with mock.patch("verify_live_install.http_get_json", side_effect=err_404):
                res = vli.verify_crates_io(
                    plat="linux",
                    crate_name="awanfs",
                    work_dir=tempfile.gettempdir(),
                    require_published=False,
                )
                self.assertEqual(res.status, "not measured: awanfs crate not published on crates.io yet (HTTP 404)")
                self.assertIsNone(res.install_duration_s)

                res_req = vli.verify_crates_io(
                    plat="linux",
                    crate_name="awanfs",
                    work_dir=tempfile.gettempdir(),
                    require_published=True,
                )
                self.assertEqual(res_req.status, "failed")
                self.assertIn("404", res_req.notes)

    def test_http_503_crates_io_never_masked_as_unpublished(self):
        with urllib.error.HTTPError(
            "https://crates.io/api/v1/crates/awanfs",
            503,
            "Service Unavailable",
            hdrs={},
            fp=io.BytesIO(b"upstream unavailable"),
        ) as err_503:
            with mock.patch("verify_live_install.http_get_json", side_effect=err_503):
                res = vli.verify_crates_io(
                    plat="linux",
                    crate_name="awanfs",
                    work_dir=tempfile.gettempdir(),
                    require_published=False,
                )
                self.assertEqual(res.status, "failed")
                self.assertIn("503", res.notes)

    def test_http_404_github_release_records_not_measured_when_unmocked(self):
        with urllib.error.HTTPError(
            "https://api.github.com/repos/iskandarnorazli/Awanfs/releases/latest",
            404,
            "Not Found",
            hdrs={},
            fp=io.BytesIO(b'{"message":"Not Found"}'),
        ) as err_404:
            with mock.patch("verify_live_install.http_get_json", side_effect=err_404):
                res_pkg = vli.verify_package_channel(
                    plat="linux",
                    arch="x86_64",
                    repo="iskandarnorazli/Awanfs",
                    release_tag=None,
                    work_dir=tempfile.gettempdir(),
                    require_published=False,
                )
                self.assertEqual(res_pkg.status, "not measured: no published GitHub release yet (HTTP 404)")

                res_inst = vli.verify_install_script_channel(
                    plat="linux",
                    arch="x86_64",
                    repo="iskandarnorazli/Awanfs",
                    release_tag=None,
                    work_dir=tempfile.gettempdir(),
                    allow_mock_release=False,
                    awanfs_bin=None,
                    require_published=False,
                )
                self.assertEqual(res_inst.status, "not measured: no published GitHub release yet (HTTP 404)")

    def test_ghcr_unpublished_vs_unexpected_failure(self):
        self.assertTrue(vli.is_ghcr_unpublished_error("Error response from daemon: manifest for ghcr.io/iskandarnorazli/awanfs:latest not found: manifest unknown"))
        self.assertTrue(vli.is_ghcr_unpublished_error("Error response from daemon: error from registry: denied\ndenied"))
        self.assertTrue(vli.is_ghcr_unpublished_error('Error response from daemon: Head "https://ghcr.io/v2/iskandarnorazli/awanfs/manifests/latest": denied'))
        self.assertFalse(vli.is_ghcr_unpublished_error("Get https://ghcr.io/v2/: net/http: TLS handshake timeout"))
        self.assertFalse(vli.is_ghcr_unpublished_error("checksum mismatch on layer sha256:deadbeef"))

    def test_ghcr_denied_unmeasured_before_release_and_fails_after_release(self):
        denied_res = vli.CommandResult(
            "docker pull ghcr.io/iskandarnorazli/awanfs:latest",
            1,
            "",
            'Error response from daemon: Head "https://ghcr.io/v2/iskandarnorazli/awanfs/manifests/latest": denied',
        )
        with urllib.error.HTTPError(
            "https://api.github.com/repos/iskandarnorazli/Awanfs/releases/latest",
            404,
            "Not Found",
            hdrs={},
            fp=io.BytesIO(b'{"message":"Not Found"}'),
        ) as err_404:
            with mock.patch("verify_live_install._docker_os_type", return_value=(True, "linux")), mock.patch(
                "verify_live_install.run_cmd", return_value=denied_res
            ), mock.patch("verify_live_install.fetch_github_release", side_effect=err_404):
                res = vli.verify_ghcr_channel(
                    plat="linux",
                    arch="x86_64",
                    image="ghcr.io/iskandarnorazli/awanfs:latest",
                    work_dir=tempfile.gettempdir(),
                    repo="iskandarnorazli/Awanfs",
                )
                self.assertEqual(res.status, "not measured: GHCR image not published yet (registry denied; no GitHub release yet)")

        with mock.patch("verify_live_install._docker_os_type", return_value=(True, "linux")), mock.patch(
            "verify_live_install.run_cmd", return_value=denied_res
        ), mock.patch("verify_live_install.fetch_github_release", return_value={"tag_name": "v0.1.0", "version": "0.1.0", "assets": {}}):
            res_after = vli.verify_ghcr_channel(
                plat="linux",
                arch="x86_64",
                image="ghcr.io/iskandarnorazli/awanfs:latest",
                work_dir=tempfile.gettempdir(),
                repo="iskandarnorazli/Awanfs",
            )
            self.assertEqual(res_after.status, "failed")
            self.assertIn("v0.1.0", res_after.notes)

    def test_tamper_checksum_flag_forces_rejection_and_nonzero_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = os.path.join(tmp, "awanfs.exe" if sys.platform == "win32" else "awanfs")
            with open(fake_bin, "wb") as fh:
                fh.write(b"fake-binary-for-tamper-test")
            out_md = os.path.join(tmp, "report.md")
            rc = vli.main([
                "--channels", "install-script",
                "--mock",
                "--awanfs-bin", fake_bin,
                "--tamper-checksum",
                "--work-dir", os.path.join(tmp, "work"),
                "--output", out_md,
            ])
            self.assertNotEqual(rc, 0)
            with open(out_md, encoding="utf-8") as fh:
                text = fh.read()
            self.assertIn("failed", text.lower())
            self.assertIn("checksum", text.lower())

    def test_broken_url_forces_nonzero_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_md = os.path.join(tmp, "report.md")
            rc = vli.main([
                "--channels", "install-script",
                "--broken-url", "http://127.0.0.1:9/nonexistent-release",
                "--work-dir", os.path.join(tmp, "work"),
                "--output", out_md,
            ])
            self.assertNotEqual(rc, 0)
            with open(out_md, encoding="utf-8") as fh:
                text = fh.read()
            self.assertIn("failed", text.lower())

    def test_package_channel_rejects_tampered_deb_sha256(self):
        deb_bytes = b"not-a-real-deb-payload"
        good_sha = hashlib.sha256(deb_bytes).hexdigest()
        rpm_bytes = b"not-a-real-rpm-payload"
        rpm_sha = hashlib.sha256(rpm_bytes).hexdigest()
        rel_info = {
            "tag_name": "v0.1.0",
            "version": "0.1.0",
            "assets": {
                "awanfs_0.1.0_amd64.deb": {"browser_download_url": "https://example.invalid/deb", "size": len(deb_bytes)},
                "awanfs_0.1.0_amd64.deb.sha256": {"browser_download_url": "https://example.invalid/deb.sha256", "size": 70},
                "awanfs-0.1.0.x86_64.rpm": {"browser_download_url": "https://example.invalid/rpm", "size": len(rpm_bytes)},
                "awanfs-0.1.0.x86_64.rpm.sha256": {"browser_download_url": "https://example.invalid/rpm.sha256", "size": 70},
            },
        }
        url_map = {
            "https://example.invalid/deb": b"TAMPERED-deb-payload!!",
            "https://example.invalid/deb.sha256": f"{good_sha}  awanfs_0.1.0_amd64.deb\n".encode("utf-8"),
            "https://example.invalid/rpm": rpm_bytes,
            "https://example.invalid/rpm.sha256": f"{rpm_sha}  awanfs-0.1.0.x86_64.rpm\n".encode("utf-8"),
        }
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch("verify_live_install.fetch_github_release", return_value=rel_info), mock.patch(
                "verify_live_install.http_get_bytes", side_effect=lambda u, **kw: url_map[u]
            ):
                res = vli.verify_package_channel(
                    plat="linux",
                    arch="x86_64",
                    repo="iskandarnorazli/Awanfs",
                    release_tag=None,
                    work_dir=tmp,
                )
        self.assertEqual(res.status, "failed")
        self.assertIn("checksum mismatch", res.notes.lower())


class ReportRenderingTests(unittest.TestCase):
    def test_render_markdown_includes_unmeasured_and_measured_rows(self):
        results = [
            vli.ChannelResult(
                channel="crates-io",
                platform="linux",
                arch="x86_64",
                status="not measured: awanfs crate not published on crates.io yet (HTTP 404)",
                version=None,
                install_duration_s=None,
                total_duration_s=None,
                download_bytes=None,
                command_count=None,
                errors_before_success=None,
                notes="HTTP 404 from crates.io/api/v1/crates/awanfs",
            ),
            vli.ChannelResult(
                channel="install-script",
                platform="linux",
                arch="x86_64",
                status="measured",
                version="0.1.0",
                install_duration_s=0.412,
                total_duration_s=1.250,
                download_bytes=12345678,
                command_count=7,
                errors_before_success=0,
                notes="live GitHub Release v0.1.0 | pipe=ok",
            ),
        ]
        md = vli.render_markdown(
            command_line="python3 scripts/verify_live_install.py",
            results=results,
            machine_info=["linux: x86_64"],
        )
        self.assertTrue(md.startswith("Command: `python3 scripts/verify_live_install.py`"))
        self.assertIn("| crates-io | linux | x86_64 | not measured: awanfs crate not published on crates.io yet (HTTP 404) | - | - | - | - | - | - |", md)
        self.assertIn("| install-script | linux | x86_64 | measured | 0.1.0 | 0.412 | 1.250 | 12345678 | 7 | 0 | live GitHub Release v0.1.0 \\| pipe=ok |", md)

    def test_json_roundtrip_and_exit_code_logic(self):
        results = [
            vli.ChannelResult(
                channel="package",
                platform="windows",
                arch="amd64",
                status="not measured: .deb/.rpm packages are Linux-only",
            ),
        ]
        self.assertEqual(vli.overall_exit_code(results), 0)
        blob = vli.serialize_report("cmd", results, ["win"])
        loaded = vli.deserialize_results(blob["results"])
        self.assertEqual(loaded, results)

        failed = [
            vli.ChannelResult(
                channel="install-script",
                platform="linux",
                arch="x86_64",
                status="failed",
                notes="checksum mismatch",
            )
        ]
        self.assertEqual(vli.overall_exit_code(failed), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
