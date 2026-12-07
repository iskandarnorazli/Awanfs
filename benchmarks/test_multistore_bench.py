"""Unit tests for benchmarks/multistore_bench.py (#727, #757)."""
import http.server
import json
import os
import sys
import tempfile
import threading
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


class _RangeMockState:
    def __init__(self, mode="206"):
        self.mode = mode
        self.objects = {}
        self.ranges_seen = []
        self.lock = threading.Lock()


def _start_range_mock_server(mode="206"):
    state = _RangeMockState(mode=mode)

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_PUT(self):
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length)
            with state.lock:
                state.objects[self.path] = body
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            with state.lock:
                data = state.objects.get(self.path)
                cur_mode = state.mode
            if data is None:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            rng = self.headers.get("Range")
            if rng:
                with state.lock:
                    state.ranges_seen.append(rng)
            if cur_mode == "500":
                self.send_response(500)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if cur_mode == "200" or not rng:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            # Parse bytes=start-end
            spec = rng.replace("bytes=", "").strip()
            start_s, end_s = spec.split("-", 1)
            start = int(start_s)
            end = min(int(end_s), len(data) - 1)
            chunk = data[start : end + 1]
            if cur_mode == "short":
                chunk = chunk[: max(1, len(chunk) // 2)]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            self.wfile.write(chunk)

        def log_message(self, format, *args):  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, state


class TestExtendedOpsAndMerge757(unittest.TestCase):
    def test_parse_ops_extended_aliases_and_defaults(self):
        self.assertEqual(mb.DEFAULT_OPS, ("PUT", "GET"))
        self.assertEqual(mb.SUPPORTED_OPS, ("PUT", "GET", "Mixed", "Range GET"))
        self.assertEqual(mb.parse_ops(""), ["PUT", "GET"])
        self.assertEqual(
            mb.parse_ops("PUT,GET,MIXED,RANGE_GET"),
            ["PUT", "GET", "Mixed", "Range GET"],
        )
        self.assertEqual(
            mb.parse_ops("Mixed,Range GET,range-get,range_get"),
            ["Mixed", "Range GET"],
        )

    def test_run_one_cell_mixed_dispatches_warp_80_20(self):
        captured = {}

        def fake_warp(**kwargs):
            captured.update(kwargs)
            return mb.cs.PointResult(
                ops_per_sec=1200.0,
                mib_per_sec=75.0,
                p50_ms=1.5,
                p99_ms=4.2,
                cpu_pct=150.0,
            )

        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(mb.cs, "_run_warp_phase_with_cpu", side_effect=fake_warp):
            pt = mb._run_one_cell(
                store="AwanFS",
                op="Mixed",
                size_bytes=64 * mb.KIB,
                concurrency=16,
                duration_sec=2.0,
                host="127.0.0.1",
                port=19000,
                server_pid=os.getpid(),
                n_cores=2,
                shares_cores=False,
                cli_cores=[2, 3],
                auth=mb.cs.S3Auth("minioadmin", "minioadmin"),
                driver="warp",
                warp_bin="/fake/warp",
                seed=42,
                data_root=tmp,
            )
        self.assertTrue(pt.measured)
        self.assertEqual(captured["op"], "mixed")
        self.assertEqual(captured["get_distrib"], 80)
        self.assertEqual(captured["put_distrib"], 20)

    def test_core_scaling_warp_phase_forwards_80_20_and_parses_mixed_json(self):
        mixed_v2 = json.dumps({
            "v": 2,
            "total": {
                "total_requests": 1000,
                "total_bytes": 65536000,
                "total_errors": 0,
                "throughput_by_client": {
                    "c1": {"bytes": 65536000, "ops": 1000, "measure_duration_millis": 2000}
                },
                "requests_by_client": {
                    "c1": [{"single_sized_requests": {"requests": 1000, "dur_median_millis": 2.4, "dur_99_millis": 6.8}}]
                },
            },
        })
        mixed_agg = json.dumps({
            "type": "mixed",
            "mixed": True,
            "mixed_server_stats": {
                "measure_duration_millis": 2000,
                "bytes": 65536000.0,
                "ops": 1000,
                "errors": 0,
            },
            "operations": [
                {"type": "GET", "skipped": False, "single_sized_requests": {"requests": 800, "dur_median_millis": 2.0, "dur_99_millis": 5.0}},
                {"type": "PUT", "skipped": False, "single_sized_requests": {"requests": 200, "dur_median_millis": 4.0, "dur_99_millis": 12.0}},
            ],
        })

        class FakeProc:
            def __init__(self, out_fh):
                self.pid = os.getpid()
                self._out = out_fh

            def wait(self, timeout=None):
                self._out.write(mixed_v2.encode("utf-8"))
                self._out.flush()
                return 0

        cmds = []

        def fake_spawn(cmd, cores, env=None, stdout=None, stderr=None):
            cmds.append(list(cmd))
            return FakeProc(stdout)

        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(mb.cs, "_spawn_pinned_stdio", side_effect=fake_spawn):
            pt = mb.cs._run_warp_phase_with_cpu(
                warp_bin="/fake/warp",
                host="127.0.0.1",
                port=19000,
                bucket=mb.cs.BUCKET,
                op="mixed",
                size=64 * mb.KIB,
                concurrency=16,
                duration_sec=2.0,
                server_pid=os.getpid(),
                n_cores=2,
                shares_cores=False,
                cli_cores=[2, 3],
                access_key="ak",
                secret_key="sk",
                objects=256,
                data_root=tmp,
                get_distrib=80,
                put_distrib=20,
            )
        self.assertTrue(pt.measured, pt.reason)
        self.assertEqual(cmds[0][cmds[0].index("--get-distrib") + 1], "80")
        self.assertEqual(cmds[0][cmds[0].index("--put-distrib") + 1], "20")
        self.assertAlmostEqual(pt.ops_per_sec, 500.0, places=2)
        self.assertAlmostEqual(pt.mib_per_sec, 31.25, places=2)

        pt_agg = mb.cs.parse_warp_json(mixed_agg)
        self.assertTrue(pt_agg.measured, pt_agg.reason)
        self.assertAlmostEqual(pt_agg.ops_per_sec, 500.0, places=2)
        self.assertAlmostEqual(pt_agg.p50_ms, 2.4, places=2)
        self.assertAlmostEqual(pt_agg.p99_ms, 6.4, places=2)

    def test_run_one_cell_mixed_python_fallback_against_local_server(self):
        server, thread, state = _start_range_mock_server(mode="206")
        try:
            port = server.server_address[1]
            auth = mb.cs.S3Auth("minioadmin", "minioadmin")
            with tempfile.TemporaryDirectory() as tmp:
                pt = mb._run_one_cell(
                    store="AwanFS",
                    op="Mixed",
                    size_bytes=4096,
                    concurrency=2,
                    duration_sec=0.2,
                    host="127.0.0.1",
                    port=port,
                    server_pid=os.getpid(),
                    n_cores=1,
                    shares_cores=False,
                    cli_cores=[0],
                    auth=auth,
                    driver="python",
                    warp_bin=None,
                    seed=42,
                    data_root=tmp,
                )
            self.assertTrue(pt.measured, pt.reason)
            self.assertGreater(pt.ops_per_sec, 0.0)
            self.assertGreater(pt.mib_per_sec, 0.0)
            self.assertTrue(any("/bench-mixed/4096/" in k for k in state.objects))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)

    def test_range_get_phase_against_local_http_server_206_200_500(self):
        server, thread, state = _start_range_mock_server(mode="206")
        try:
            port = server.server_address[1]
            auth = mb.cs.S3Auth("minioadmin", "minioadmin")
            with tempfile.TemporaryDirectory() as tmp:
                pt_ok = mb._run_one_cell(
                    store="AwanFS",
                    op="Range GET",
                    size_bytes=64 * mb.KIB,
                    concurrency=2,
                    duration_sec=0.25,
                    host="127.0.0.1",
                    port=port,
                    server_pid=os.getpid(),
                    n_cores=1,
                    shares_cores=False,
                    cli_cores=[0],
                    auth=auth,
                    driver="warp",
                    warp_bin="/fake/warp",
                    seed=42,
                    data_root=tmp,
                )
                self.assertTrue(pt_ok.measured, pt_ok.reason)
                self.assertGreater(pt_ok.ops_per_sec, 0.0)
                self.assertGreater(pt_ok.mib_per_sec, 0.0)
                self.assertGreaterEqual(pt_ok.p50_ms, 0.0)
                self.assertGreaterEqual(pt_ok.p99_ms, 0.0)
                self.assertTrue(state.ranges_seen)
                self.assertTrue(all(r == "bytes=0-4095" for r in state.ranges_seen))

                # Small object (< 4096) requests exact object range bytes=0-2047
                state.ranges_seen.clear()
                pt_small = mb._run_range_get_phase_with_cpu(
                    host="127.0.0.1",
                    port=port,
                    bucket=mb.cs.BUCKET,
                    size_bytes=2048,
                    concurrency=1,
                    duration_sec=0.15,
                    server_pid=os.getpid(),
                    shares_cores=False,
                    cli_cores=[0],
                    auth=auth,
                    seed=42,
                )
                self.assertTrue(pt_small.measured, pt_small.reason)
                self.assertTrue(all(r == "bytes=0-2047" for r in state.ranges_seen))

                # Server returning HTTP 200 (ignoring Range) must NOT be treated as measured
                state.mode = "200"
                pt_200 = mb._run_range_get_phase_with_cpu(
                    host="127.0.0.1",
                    port=port,
                    bucket=mb.cs.BUCKET,
                    size_bytes=64 * mb.KIB,
                    concurrency=1,
                    duration_sec=0.15,
                    server_pid=os.getpid(),
                    shares_cores=False,
                    cli_cores=[0],
                    auth=auth,
                    seed=42,
                )
                self.assertFalse(pt_200.measured)
                self.assertIn("200", pt_200.reason)

                # Server returning HTTP 500 must fail with measured=False
                state.mode = "500"
                pt_500 = mb._run_range_get_phase_with_cpu(
                    host="127.0.0.1",
                    port=port,
                    bucket=mb.cs.BUCKET,
                    size_bytes=64 * mb.KIB,
                    concurrency=1,
                    duration_sec=0.15,
                    server_pid=os.getpid(),
                    shares_cores=False,
                    cli_cores=[0],
                    auth=auth,
                    seed=42,
                )
                self.assertFalse(pt_500.measured)
                self.assertTrue(pt_500.reason)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)

    def test_merge_report_jsons_and_cli_precedence(self):
        rec_c1_measured = mb.CellRecord(
            store="AwanFS",
            op="PUT",
            size="4KiB",
            size_bytes=4096,
            cores=1,
            concurrency=16,
            status="measured",
            reason="",
            ops_per_sec=4000.0,
            mib_per_sec=15.625,
            p50_ms=2.0,
            p99_ms=5.0,
            cpu_pct=95.0,
            ops_per_busy_core=4210.5,
            shares_cores=False,
            wall_sec=2.0,
            runs_measured=2,
            runs_requested=2,
        )
        rec_c1_unmeasured_overlap = mb.CellRecord(
            store="AwanFS",
            op="PUT",
            size="4KiB",
            size_bytes=4096,
            cores=1,
            concurrency=16,
            status="not_measured",
            reason="timeout in slice B",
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
        )
        rec_c2_unmeasured = mb.CellRecord(
            store="AwanFS",
            op="Mixed",
            size="64KiB",
            size_bytes=65536,
            cores=2,
            concurrency=16,
            status="not_measured",
            reason="not run in slice A",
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
        )
        rec_c2_measured = mb.CellRecord(
            store="AwanFS",
            op="Mixed",
            size="64KiB",
            size_bytes=65536,
            cores=2,
            concurrency=16,
            status="measured",
            reason="",
            ops_per_sec=2500.0,
            mib_per_sec=156.25,
            p50_ms=3.0,
            p99_ms=8.0,
            cpu_pct=180.0,
            ops_per_busy_core=1388.9,
            shares_cores=False,
            wall_sec=2.0,
            runs_measured=2,
            runs_requested=2,
        )
        p1 = mb.build_json_report(
            command="python3 benchmarks/multistore_bench.py --cores 1 --ops PUT",
            run_id="111001",
            stores=["AwanFS"],
            ops=["PUT", "Mixed"],
            sizes=[("4KiB", 4096), ("64KiB", 65536)],
            concurrencies=[16],
            cores=[1, 2],
            runs=2,
            duration_sec=2.0,
            driver="warp",
            seed=42,
            records=[rec_c1_measured, rec_c2_unmeasured],
        )
        p2 = mb.build_json_report(
            command="python3 benchmarks/multistore_bench.py --cores 2 --ops Mixed",
            run_id="222002",
            stores=["AwanFS"],
            ops=["PUT", "Mixed"],
            sizes=[("4KiB", 4096), ("64KiB", 65536)],
            concurrencies=[16],
            cores=[1, 2],
            runs=2,
            duration_sec=2.0,
            driver="warp",
            seed=42,
            records=[rec_c1_unmeasured_overlap, rec_c2_measured],
        )
        # Preserve an explicit per-record run_id override on one record
        p2["records"][1]["run_id"] = "222999"

        with tempfile.TemporaryDirectory() as tmp:
            in1 = os.path.join(tmp, "core1.json")
            in2 = os.path.join(tmp, "core2.json")
            out_md = os.path.join(tmp, "merged.md")
            out_json = os.path.join(tmp, "merged.json")
            with open(in1, "w", encoding="utf-8") as fh:
                json.dump(p1, fh)
            with open(in2, "w", encoding="utf-8") as fh:
                json.dump(p2, fh)

            merged = mb.merge_report_jsons([in1, in2])
            self.assertEqual(merged["summary"]["total_cells"], 2)
            self.assertEqual(merged["summary"]["measured_cells"], 2)
            self.assertEqual(merged["summary"]["unmeasured_cells"], 0)
            self.assertEqual(merged["run_ids"], ["111001", "222002", "222999"])
            self.assertEqual(len(merged["commands"]), 2)

            by_key = {(r["op"], r["cores"]): r for r in merged["records"]}
            # Measured wins even when later file has not_measured
            self.assertEqual(by_key[("PUT", 1)]["status"], "measured")
            self.assertEqual(by_key[("PUT", 1)]["run_id"], "111001")
            # Measured wins even when earlier file had not_measured, and explicit per-record run_id preserved
            self.assertEqual(by_key[("Mixed", 2)]["status"], "measured")
            self.assertEqual(by_key[("Mixed", 2)]["run_id"], "222999")

            rc = mb.main([
                "--merge-inputs", in1, in2,
                "--output", out_md,
                "--json-out", out_json,
            ])
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.isfile(out_md))
            self.assertTrue(os.path.isfile(out_json))
            with open(out_json, encoding="utf-8") as fh:
                cli_json = json.load(fh)
            self.assertEqual(cli_json["summary"]["measured_cells"], 2)
            with open(out_md, encoding="utf-8") as fh:
                md_text = fh.read()
            self.assertIn("Mixed", md_text)
            self.assertIn("4,000", md_text)
            self.assertIn("2,500", md_text)
            self.assertNotIn("\u2014", md_text)


if __name__ == "__main__":
    unittest.main()
