"""Unit tests for benchmarks/multistore_bench.py (#727)."""
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import multistore_bench as mb  # noqa: E402


class TestConfigMatrix(unittest.TestCase):
    def test_defaults_cover_required_stores_sizes_ops_concurrencies_cores(self):
        self.assertEqual(
            mb.DEFAULT_STORES,
            ("AwanFS", "MinIO", "RustFS", "Garage", "SeaweedFS", "HS5", "VersityGW"),
        )
        self.assertEqual(
            mb.DEFAULT_SIZES,
            ("4KiB", "16KiB", "64KiB", "1MiB", "16MiB", "64MiB", "256MiB", "1GiB"),
        )
        self.assertEqual(mb.DEFAULT_OPS, ("PUT", "GET"))
        self.assertEqual(mb.DEFAULT_CONCURRENCIES, (1, 16, 64))
        self.assertEqual(mb.DEFAULT_CORES, (1, 2, 4))

    def test_parse_sizes_valid_and_invalid(self):
        parsed = mb.parse_sizes("4KiB,16KiB,64KiB,1MiB,16MiB,64MiB,256MiB,1GiB")
        self.assertEqual(
            parsed,
            [
                ("4KiB", 4 * 1024),
                ("16KiB", 16 * 1024),
                ("64KiB", 64 * 1024),
                ("1MiB", 1024 * 1024),
                ("16MiB", 16 * 1024 * 1024),
                ("64MiB", 64 * 1024 * 1024),
                ("256MiB", 256 * 1024 * 1024),
                ("1GiB", 1024 * 1024 * 1024),
            ],
        )
        with self.assertRaises(ValueError):
            mb.parse_sizes("2MiB")

    def test_parse_stores_ops_concurrencies_cores(self):
        self.assertEqual(mb.parse_stores("awanfs,hs5,versitygw"), ["AwanFS", "HS5", "VersityGW"])
        self.assertEqual(mb.parse_ops("put,get"), ["PUT", "GET"])
        self.assertEqual(mb.parse_concurrencies("1,16,64"), [1, 16, 64])
        self.assertEqual(mb.parse_cores("1,2,4"), [1, 2, 4])
        with self.assertRaises(ValueError):
            mb.parse_stores("UnknownStore")
        with self.assertRaises(ValueError):
            mb.parse_ops("DELETE")
        with self.assertRaises(ValueError):
            mb.parse_concurrencies("0")
        with self.assertRaises(ValueError):
            mb.parse_cores("0")

    def test_build_matrix_plan_count(self):
        plan = mb.build_matrix_plan(
            stores=mb.DEFAULT_STORES,
            ops=mb.DEFAULT_OPS,
            sizes=mb.DEFAULT_SIZES,
            cores=mb.DEFAULT_CORES,
            concurrencies=mb.DEFAULT_CONCURRENCIES,
        )
        # 7 stores * 2 ops * 8 sizes * 3 cores * 3 concurrencies = 1008 cells
        self.assertEqual(len(plan), 7 * 2 * 8 * 3 * 3)


class TestResourceGuardsAndTiming(unittest.TestCase):
    def test_inflight_ram_guard_marks_unsafe_large_concurrency_cells(self):
        # 2 GiB budget, 20 GiB free disk
        free_disk = 20 * 1024 * mb.MIB
        max_inflight = 2048 * mb.MIB
        self.assertIsNone(mb.check_cell_resource_budget(4 * 1024, 64, free_disk, max_inflight))
        self.assertIsNone(mb.check_cell_resource_budget(16 * mb.MIB, 64, free_disk, max_inflight))
        self.assertIsNone(mb.check_cell_resource_budget(64 * mb.MIB, 16, free_disk, max_inflight))
        self.assertIsNone(mb.check_cell_resource_budget(1024 * mb.MIB, 1, free_disk, max_inflight))

        reason_64m_64 = mb.check_cell_resource_budget(64 * mb.MIB, 64, free_disk, max_inflight)
        self.assertIsNotNone(reason_64m_64)
        self.assertIn("RAM", reason_64m_64)

        reason_1g_16 = mb.check_cell_resource_budget(1024 * mb.MIB, 16, free_disk, max_inflight)
        self.assertIsNotNone(reason_1g_16)
        self.assertIn("RAM", reason_1g_16)

    def test_disk_guard_rejects_insufficient_free_space(self):
        # Only 512 MiB free disk for 1 GiB object
        reason = mb.check_cell_resource_budget(1024 * mb.MIB, 1, 512 * mb.MIB, 2048 * mb.MIB)
        self.assertIsNotNone(reason)
        self.assertIn("disk", reason.lower())

    def test_warp_objects_and_duration_scale_for_large_objects(self):
        self.assertEqual(mb.warp_objects_for_size(4 * 1024, 64), 256)
        self.assertEqual(mb.warp_objects_for_size(16 * mb.MIB, 16), 16)
        self.assertEqual(mb.warp_objects_for_size(256 * mb.MIB, 1), 2)
        self.assertEqual(mb.warp_objects_for_size(1024 * mb.MIB, 1), 2)
        self.assertEqual(mb.phase_duration_for_size(4 * 1024, 2.0), 2.0)
        self.assertGreaterEqual(mb.phase_duration_for_size(1024 * mb.MIB, 2.0), 12.0)


class TestStoreRunnersAndDiscovery(unittest.TestCase):
    def test_hs5_default_argv_has_no_manual_commit_or_wal(self):
        argv = mb.hs5_run_argv("/tmp/hs5", 19000, "/tmp/data", "root", "secretpass", "bench-bucket")
        self.assertEqual(argv[:2], ["/tmp/hs5", "run"])
        self.assertNotIn("--manual-commit", argv)
        self.assertNotIn("--wal-mode", argv)
        self.assertIn("--init-create-bucket", argv)

    def test_versitygw_default_argv_has_no_fsync_override(self):
        argv = mb.versitygw_run_argv("/tmp/versitygw", 19001, "/tmp/data", "/tmp/iam", "ak", "sk")
        self.assertEqual(argv[0], "/tmp/versitygw")
        self.assertIn("posix", argv)
        self.assertNotIn("--fsync", argv)
        self.assertEqual(argv[-1], "/tmp/data")

    def test_asset_selection_and_sha256_verification(self):
        self.assertEqual(mb.pick_hs5_asset("linux", "x86_64"), "hs5-amd64-musl.xz")
        self.assertEqual(mb.pick_hs5_asset("linux", "aarch64"), "hs5-arm64-musl.xz")
        self.assertIsNone(mb.pick_hs5_asset("win32", "AMD64"))

        self.assertEqual(mb.pick_versitygw_asset("linux", "x86_64"), "versitygw_v1.11.0_Linux_x86_64.tar.gz")
        self.assertEqual(mb.pick_versitygw_asset("linux", "arm64"), "versitygw_v1.11.0_Linux_arm64.tar.gz")
        self.assertEqual(mb.pick_versitygw_asset("win32", "AMD64"), "versitygw_v1.11.0_Windows_x86_64.zip")

        mb.verify_sha256(b"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        with self.assertRaises(ValueError):
            mb.verify_sha256(b"abc", "0" * 64)

    def test_store_startup_failure_marks_not_measured_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            def failing_starter(_n_cores):
                raise RuntimeError("binary missing on this host")

            cells = mb.measure_store_cells(
                store="HS5",
                starter=failing_starter,
                n_cores=2,
                cli_cores=[2, 3],
                shares_cores=False,
                ops=["PUT", "GET"],
                sizes=[("4KiB", 4096)],
                concurrencies=[1, 16],
                duration_sec=1.0,
                data_root=tmp,
                driver="python",
                warp_bin=None,
            )
            self.assertEqual(len(cells), 4)
            for rec in cells.values():
                self.assertFalse(rec.measured)
                self.assertIn("binary missing on this host", rec.reason)

    def test_runner_cleans_data_dir_and_log_after_phase(self):
        with tempfile.TemporaryDirectory() as tmp:
            created_dir = os.path.join(tmp, "srv_data")
            log_file = os.path.join(tmp, "srv.log")
            os.makedirs(created_dir, exist_ok=True)
            with open(log_file, "w", encoding="utf-8") as fh:
                fh.write("stderr output\n")
            fake_proc = mock.MagicMock()
            fake_proc.pid = 999999
            fake_proc.poll.return_value = None

            def fake_starter(_n_cores):
                return fake_proc, 19999, created_dir, log_file, None

            with mock.patch.object(mb, "_run_one_cell", return_value=mb.cs.PointResult(ops_per_sec=100.0, mib_per_sec=1.0, p50_ms=1.0, p99_ms=2.0)), \
                 mock.patch.object(mb.cs, "_stop_proc") as stop_mock, \
                 mock.patch.object(mb.cs, "pin_process"):
                cells = mb.measure_store_cells(
                    store="AwanFS",
                    starter=fake_starter,
                    n_cores=1,
                    cli_cores=[1],
                    shares_cores=False,
                    ops=["PUT"],
                    sizes=[("4KiB", 4096)],
                    concurrencies=[1],
                    duration_sec=1.0,
                    data_root=tmp,
                    driver="warp",
                    warp_bin="/fake/warp",
                )
            self.assertTrue(cells[("PUT", "4KiB", 1)].measured)
            stop_mock.assert_called_once_with(fake_proc)
            self.assertFalse(os.path.exists(created_dir))
            self.assertFalse(os.path.exists(log_file))


class TestExportAndRendering(unittest.TestCase):
    def _sample_records(self):
        return [
            mb.CellRecord(
                store="AwanFS",
                op="PUT",
                size="4KiB",
                size_bytes=4096,
                cores=2,
                concurrency=16,
                status="measured",
                reason="",
                ops_per_sec=5000.0,
                mib_per_sec=19.53,
                p50_ms=3.1,
                p99_ms=7.2,
                cpu_pct=140.0,
                ops_per_busy_core=3571.4,
                shares_cores=False,
                wall_sec=2.0,
                runs_measured=2,
                runs_requested=2,
            ),
            mb.CellRecord(
                store="MinIO",
                op="PUT",
                size="4KiB",
                size_bytes=4096,
                cores=2,
                concurrency=16,
                status="measured",
                reason="",
                ops_per_sec=2000.0,
                mib_per_sec=7.81,
                p50_ms=7.5,
                p99_ms=15.0,
                cpu_pct=150.0,
                ops_per_busy_core=1333.3,
                shares_cores=False,
                wall_sec=2.0,
                runs_measured=2,
                runs_requested=2,
            ),
            # Unfavorable row for AwanFS (Garage faster without fsync)
            mb.CellRecord(
                store="AwanFS",
                op="PUT",
                size="1GiB",
                size_bytes=1024 * mb.MIB,
                cores=2,
                concurrency=1,
                status="measured",
                reason="",
                ops_per_sec=0.40,
                mib_per_sec=409.6,
                p50_ms=2500.0,
                p99_ms=2700.0,
                cpu_pct=110.0,
                ops_per_busy_core=0.36,
                shares_cores=False,
                wall_sec=12.0,
                runs_measured=2,
                runs_requested=2,
            ),
            mb.CellRecord(
                store="Garage",
                op="PUT",
                size="1GiB",
                size_bytes=1024 * mb.MIB,
                cores=2,
                concurrency=1,
                status="measured",
                reason="",
                ops_per_sec=0.60,
                mib_per_sec=614.4,
                p50_ms=1660.0,
                p99_ms=1800.0,
                cpu_pct=130.0,
                ops_per_busy_core=0.46,
                shares_cores=False,
                wall_sec=12.0,
                runs_measured=2,
                runs_requested=2,
            ),
            mb.CellRecord(
                store="HS5",
                op="PUT",
                size="1GiB",
                size_bytes=1024 * mb.MIB,
                cores=2,
                concurrency=16,
                status="not_measured",
                reason="estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)",
                ops_per_sec=None,
                mib_per_sec=None,
                p50_ms=None,
                p99_ms=None,
                cpu_pct=None,
                ops_per_busy_core=None,
                shares_cores=False,
                wall_sec=None,
                runs_measured=0,
                runs_requested=2,
            ),
        ]

    def test_json_schema_and_unfavorable_rows(self):
        records = self._sample_records()
        payload = mb.build_json_report(
            command="python benchmarks/multistore_bench.py --runs 2",
            run_id="999999",
            stores=["AwanFS", "MinIO", "Garage", "HS5"],
            ops=["PUT"],
            sizes=[("4KiB", 4096), ("1GiB", 1024 * mb.MIB)],
            concurrencies=[1, 16],
            cores=[2],
            runs=2,
            duration_sec=2.0,
            driver="warp",
            seed=42,
            records=records,
        )
        encoded = json.dumps(payload)
        decoded = json.loads(encoded)
        self.assertEqual(decoded["schema_version"], 1)
        self.assertEqual(decoded["issue"], 727)
        self.assertEqual(decoded["run_id"], "999999")
        self.assertEqual(decoded["summary"]["total_cells"], 5)
        self.assertEqual(decoded["summary"]["measured_cells"], 4)
        self.assertEqual(decoded["summary"]["unmeasured_cells"], 1)
        unfav = decoded["summary"]["unfavorable_rows"]
        self.assertEqual(len(unfav), 1)
        self.assertEqual(unfav[0]["competitor"], "Garage")
        self.assertEqual(unfav[0]["size"], "1GiB")
        self.assertAlmostEqual(unfav[0]["ratio"], 1.5, places=2)

    def test_markdown_includes_command_run_id_unfavorable_rows_and_not_measured(self):
        records = self._sample_records()
        payload = mb.build_json_report(
            command="python benchmarks/multistore_bench.py --runs 2",
            run_id="999999",
            stores=["AwanFS", "MinIO", "Garage", "HS5"],
            ops=["PUT"],
            sizes=[("4KiB", 4096), ("1GiB", 1024 * mb.MIB)],
            concurrencies=[1, 16],
            cores=[2],
            runs=2,
            duration_sec=2.0,
            driver="warp",
            seed=42,
            records=records,
        )
        md = mb.render_markdown(payload)
        first_line = md.splitlines()[0]
        self.assertIn("python benchmarks/multistore_bench.py --runs 2", first_line)
        self.assertIn("999999", first_line)
        self.assertIn("Unfavorable Rows", md)
        self.assertIn("Garage", md)
        self.assertIn("not measured: estimated in-flight working set (16384 MiB) exceeds safe RAM budget (2048 MiB)", md)
        self.assertNotIn("\u2014", md)

    def test_end_to_end_cli_writes_md_and_json_on_missing_binaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            md_path = os.path.join(tmp, "out", "report.md")
            json_path = os.path.join(tmp, "out", "report.json")
            rc = mb.main([
                "--stores", "AwanFS,HS5",
                "--ops", "PUT",
                "--sizes", "4KiB",
                "--concurrencies", "1",
                "--cores", "1",
                "--runs", "1",
                "--driver", "python",
                "--data-dir", tmp,
                "--run-id", "424242",
                "--awanfs-bin", os.path.join(tmp, "missing_awanfs"),
                "--hs5-bin", os.path.join(tmp, "missing_hs5"),
                "--output", md_path,
                "--json-out", json_path,
            ])
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.isfile(md_path))
            self.assertTrue(os.path.isfile(json_path))
            with open(json_path, encoding="utf-8") as fh:
                data = json.load(fh)
            self.assertEqual(data["run_id"], "424242")
            self.assertEqual(data["summary"]["total_cells"], 2)
            self.assertEqual(data["summary"]["unmeasured_cells"], 2)
            with open(md_path, encoding="utf-8") as fh:
                md = fh.read()
            self.assertIn("(run 424242)", md.splitlines()[0])
            self.assertIn("not measured:", md)


if __name__ == "__main__":
    unittest.main()
