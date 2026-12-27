"""Self-tests for core_scaling.py: pinning, scaling, CPU %, unmeasured gaps, charts, and report."""
import math
import os
import re
import sys
import tempfile
import types
import unittest
from unittest import mock
from contextlib import redirect_stdout
import io

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import core_scaling as cs  # noqa: E402


def _make_fake_matplotlib():
    """Minimal recording matplotlib/pyplot stub when matplotlib is not installed."""
    saved_paths = []
    created_figures = []

    class FakeLine:
        def __init__(self, x, y, linestyle="-", marker=None, label="", **kwargs):
            self._x = list(x)
            self._y = list(y)
            self._linestyle = linestyle
            self._marker = marker
            self._label = label

        def get_xdata(self):
            return list(self._x)

        def get_ydata(self):
            return list(self._y)

        def get_linestyle(self):
            return self._linestyle

        def get_marker(self):
            return self._marker

        def get_label(self):
            return self._label

    class FakeAxes:
        def __init__(self):
            self.lines = []
            self.images = []
            self.bars = []
            self.texts = []
            self._title = ""
            self._xlabel = ""
            self._ylabel = ""
            self._xscale = "linear"
            self._xbase = None
            self._xticks = []
            self._xticklabels = []
            self._yticks = []
            self._yticklabels = []
            self._ylim = (0.0, 1.0)
            self._ylim_set = False

        def plot(self, x, y, linestyle="-", marker=None, label="", **kwargs):
            line = FakeLine(x, y, linestyle=linestyle, marker=marker, label=label, **kwargs)
            self.lines.append(line)
            return [line]

        def axhline(self, y=0, linestyle="-", label="", **kwargs):
            line = FakeLine([0, 1], [y, y], linestyle=linestyle, marker=None, label=label, **kwargs)
            self.lines.append(line)
            return line

        def bar(self, x, height, width=0.8, label="", **kwargs):
            xs = list(x)
            hs = list(height)
            self.bars.append({"x": xs, "height": hs, "width": width, "label": label, **kwargs})
            if label:
                self.lines.append(FakeLine(xs, hs, label=label))
            return [types.SimpleNamespace(get_height=lambda h=h: h) for h in hs]

        def legend(self, *args, **kwargs):
            pass

        def imshow(self, data, **kwargs):
            rows = [list(r) for r in data]
            img = types.SimpleNamespace(data=rows, kwargs=kwargs)
            self.images.append(img)
            return img

        def text(self, x, y, s, **kwargs):
            self.texts.append((x, y, s))

        def set_title(self, t, **kwargs):
            self._title = t

        def get_title(self):
            return self._title

        def set_xlabel(self, s):
            self._xlabel = s

        def get_xlabel(self):
            return self._xlabel

        def set_ylabel(self, s):
            self._ylabel = s

        def get_ylabel(self):
            return self._ylabel

        def set_xscale(self, scale, base=10):
            self._xscale = scale
            self._xbase = base

        def get_xscale(self):
            return self._xscale

        def set_xticks(self, ticks):
            self._xticks = list(ticks)

        def get_xticks(self):
            return list(self._xticks)

        def set_xticklabels(self, labels, **kwargs):
            self._xticklabels = list(labels)

        def get_xticklabels(self):
            return [types.SimpleNamespace(get_text=lambda s=s: s) for s in self._xticklabels]

        def set_yticks(self, ticks):
            self._yticks = list(ticks)

        def get_yticks(self):
            return list(self._yticks)

        def set_yticklabels(self, labels, **kwargs):
            self._yticklabels = list(labels)

        def set_ylim(self, bottom=None, top=None):
            if isinstance(bottom, (tuple, list)):
                bottom, top = bottom
            self._ylim = (float(bottom), float(top))
            self._ylim_set = True

        def get_ylim(self):
            return self._ylim

        def grid(self, *args, **kwargs):
            pass

        def get_legend_handles_labels(self):
            return self.lines, [ln.get_label() for ln in self.lines]

    class FakeFigure:
        def __init__(self, axes, grid=None):
            self.axes = axes
            self.grid = grid
            self._suptitle = ""
            self.colorbars = []

        def suptitle(self, t, **kwargs):
            self._suptitle = t

        def legend(self, *args, **kwargs):
            pass

        def colorbar(self, mappable, ax=None, **kwargs):
            cb = types.SimpleNamespace(mappable=mappable, ax=ax, set_label=lambda *a, **kw: None)
            self.colorbars.append(cb)
            return cb

        def tight_layout(self, *args, **kwargs):
            pass

        def savefig(self, path, **kwargs):
            saved_paths.append(path)
            with open(path, "wb") as fh:
                fh.write(b"fake-chart")

    def subplots(nrows=1, ncols=1, **kwargs):
        if nrows > 1 and ncols > 1:
            grid = [[FakeAxes() for _ in range(ncols)] for _ in range(nrows)]
            flat = [ax for row in grid for ax in row]
            fig = FakeFigure(flat, grid=grid)
            created_figures.append(fig)
            return fig, grid
        axes = [FakeAxes() for _ in range(nrows * ncols)]
        fig = FakeFigure(axes)
        created_figures.append(fig)
        return fig, axes if len(axes) > 1 else axes[0]

    class FakeCmap:
        def copy(self):
            return FakeCmap()

        def set_bad(self, *args, **kwargs):
            pass

    def get_cmap(name=None):
        return FakeCmap()

    def close(fig=None):
        pass

    plt_mod = types.ModuleType("matplotlib.pyplot")
    plt_mod.subplots = subplots
    plt_mod.close = close
    plt_mod.get_cmap = get_cmap
    mpl_mod = types.ModuleType("matplotlib")
    mpl_mod.use = lambda *args, **kwargs: None
    mpl_mod.pyplot = plt_mod
    return mpl_mod, plt_mod, created_figures, saved_paths


def _sample_results():
    cores = [1, 2, 4]
    results = {}
    for wkey, _label, _mode, _sz in cs.WORKLOADS:
        results[wkey] = {
            "AwanFS": {
                1: cs.PointResult(ops_per_sec=10000.0, p50_ms=1.5, p99_ms=4.0, cpu_pct=90.0, ops_per_busy_core=11111.1),
                2: cs.PointResult(ops_per_sec=19000.0, p50_ms=1.6, p99_ms=4.2, cpu_pct=180.0, ops_per_busy_core=10555.6),
                4: cs.PointResult(ops_per_sec=35000.0, p50_ms=1.8, p99_ms=5.0, cpu_pct=350.0, ops_per_busy_core=10000.0, shares_cores=True),
            },
            "MinIO": {
                1: cs.PointResult(ops_per_sec=4000.0, p50_ms=3.8, p99_ms=9.0, cpu_pct=95.0, ops_per_busy_core=4210.5),
                2: cs.PointResult(ops_per_sec=7200.0, p50_ms=4.1, p99_ms=10.5, cpu_pct=190.0, ops_per_busy_core=3789.5),
                4: cs.PointResult(ops_per_sec=12000.0, p50_ms=4.5, p99_ms=12.0, cpu_pct=360.0, ops_per_busy_core=3333.3, shares_cores=True),
            },
            "RustFS": {
                1: cs.PointResult(reason="rustfs binary not found"),
                2: cs.PointResult(reason="rustfs binary not found"),
                4: cs.PointResult(reason="rustfs binary not found"),
            },
            "Garage": {
                1: cs.PointResult(ops_per_sec=3200.0, p50_ms=4.2, p99_ms=11.0, cpu_pct=88.0, ops_per_busy_core=3636.4),
                2: cs.PointResult(ops_per_sec=6100.0, p50_ms=4.4, p99_ms=11.5, cpu_pct=175.0, ops_per_busy_core=3485.7),
                4: cs.PointResult(ops_per_sec=11000.0, p50_ms=4.8, p99_ms=13.0, cpu_pct=340.0, ops_per_busy_core=3235.3, shares_cores=True),
            },
            "SeaweedFS": {
                1: cs.PointResult(ops_per_sec=4500.0, p50_ms=3.2, p99_ms=8.5, cpu_pct=92.0, ops_per_busy_core=4891.3),
                2: cs.PointResult(ops_per_sec=8500.0, p50_ms=3.4, p99_ms=9.2, cpu_pct=185.0, ops_per_busy_core=4594.6),
                4: cs.PointResult(ops_per_sec=15000.0, p50_ms=3.9, p99_ms=10.8, cpu_pct=355.0, ops_per_busy_core=4225.4, shares_cores=True),
            },
        }
    return cores, results


class PinningTests(unittest.TestCase):
    def test_linux_pinning_command_uses_taskset(self):
        self.assertEqual(cs.pinning_command(["awanfs", "--port", "9000"], 1, "linux"),
                         ["taskset", "-c", "0", "awanfs", "--port", "9000"])
        self.assertEqual(cs.pinning_command(["awanfs", "--port", "9000"], 4, "linux"),
                         ["taskset", "-c", "0-3", "awanfs", "--port", "9000"])

    def test_windows_pinning_leaves_argv_and_pins_via_psutil(self):
        argv = ["awanfs.exe", "--port", "9000"]
        self.assertEqual(cs.pinning_command(argv, 4, "win32"), argv)

        calls = []

        class FakeProc:
            def __init__(self, pid):
                calls.append(("init", pid))

            def cpu_affinity(self, cpus):
                calls.append(("affinity", list(cpus)))

        fake_psutil = types.SimpleNamespace(Process=FakeProc)
        with mock.patch.dict(sys.modules, {"psutil": fake_psutil}):
            ok = cs.pin_process(1234, [0, 1, 2, 3])
        self.assertTrue(ok)
        self.assertEqual(calls, [("init", 1234), ("affinity", [0, 1, 2, 3])])

    def test_client_cores_use_remaining_cores_or_share(self):
        self.assertEqual(cs.client_cores_for(1, 4), ([1, 2, 3], False))
        self.assertEqual(cs.client_cores_for(2, 4), ([2, 3], False))
        self.assertEqual(cs.client_cores_for(4, 4), ([0, 1, 2, 3], True))


class PinAtStartTests(unittest.TestCase):
    """#474: on Windows a server starts already pinned: the parent takes the server's cores just
    for the spawn, so the child inherits them, as `taskset` gives on Linux."""

    def _fake_psutil(self, events, start=(0, 1, 2, 3)):
        state = {"aff": list(start)}

        class FakeSelf:
            def cpu_affinity(self, cores=None):
                if cores is None:
                    return list(state["aff"])
                events.append(("set", list(cores)))
                state["aff"] = list(cores)

        return types.SimpleNamespace(Process=lambda pid=None: FakeSelf())

    def test_windows_spawn_happens_inside_the_server_cores_then_restores(self):
        events = []
        fake = self._fake_psutil(events)

        class FakeProc:
            pid = 4242

        def fake_popen(argv, **kw):
            events.append(("popen", list(argv)))
            return FakeProc()

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(sys.modules, {"psutil": fake}), \
                mock.patch.object(cs.sys, "platform", "win32"), \
                mock.patch.object(cs.subprocess, "Popen", side_effect=fake_popen), \
                mock.patch.object(cs, "pin_process", return_value=True):
            cs._spawn_pinned(["awanfs.exe", "--port", "9000"], 2, os.path.join(d, "log"))
        self.assertEqual(events, [("set", [0, 1]), ("popen", ["awanfs.exe", "--port", "9000"]), ("set", [0, 1, 2, 3])])

    def test_linux_spawn_uses_taskset_and_leaves_the_parent_alone(self):
        events = []
        fake = self._fake_psutil(events)

        class FakeProc:
            pid = 4242

        def fake_popen(argv, **kw):
            events.append(("popen", list(argv)))
            return FakeProc()

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(sys.modules, {"psutil": fake}), \
                mock.patch.object(cs.sys, "platform", "linux"), \
                mock.patch.object(cs.shutil, "which", return_value="/usr/bin/taskset"), \
                mock.patch.object(cs.subprocess, "Popen", side_effect=fake_popen), \
                mock.patch.object(cs, "pin_process", return_value=True):
            cs._spawn_pinned(["awanfs", "--port", "9000"], 2, os.path.join(d, "log"))
        self.assertEqual(events, [("popen", ["taskset", "-c", "0-1", "awanfs", "--port", "9000"])])

    @unittest.skipUnless(sys.platform == "win32", "Windows only")
    def test_a_real_child_sees_its_cores_as_its_first_act(self):
        try:
            import psutil  # noqa: F401
        except ImportError:
            self.skipTest("psutil not installed")
        if (os.cpu_count() or 1) < 2:
            self.skipTest("fewer than two CPUs")
        before = psutil.Process().cpu_affinity()
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "out.txt")
            log = os.path.join(d, "log")
            child = [sys.executable, "-c", f"import psutil; open({out!r}, 'w').write(repr(psutil.Process().cpu_affinity()))"]
            with mock.patch.object(cs, "pin_process", return_value=True):
                proc = cs._spawn_pinned(child, 1, log)
            proc.wait(timeout=60)
            with open(out) as f:
                self.assertEqual(f.read(), "[0]")
        self.assertEqual(psutil.Process().cpu_affinity(), before, "the parent's affinity is restored")


class TwoBuildsTests(unittest.TestCase):
    """#459: `--server-bin-b` runs a second AwanFS build next to the first, alternating, and the
    report puts A, B and the change side by side."""

    def _args(self, **kw):
        base = dict(
            pattern="seq-write", sizes="4KiB", concurrencies="16", prefill_size="1MiB", memory_budget="",
            servers="AwanFS", fast_every_concurrency=False, runs=2, duration=1.0, seed=42, client_procs=1,
            output="", durability="group", compare_fast=False, profile_threads_cores="", server_bin_b="/b/awanfs",
        )
        base.update(kw)
        return types.SimpleNamespace(**base)

    def test_builds_alternate_and_b_uses_its_binary(self):
        started, measured = [], []

        def fake_start_awanfs(server_bin, n, data_root, memory_budget=None, durability="group"):
            started.append(server_bin)
            return ("proc", 1, "log")

        def fake_measure(server_name, starter, **kw):
            starter()
            measured.append(server_name)
            ops = 1000.0 if server_name == "AwanFS" else 1100.0
            return {("seq-write", 4 * cs.KIB, 16): cs.PointResult(ops_per_sec=ops, mib_per_sec=ops / 256, p50_ms=1.0, p99_ms=2.0, cpu_pct=100.0)}

        with tempfile.TemporaryDirectory() as d:
            a = self._args(output=os.path.join(d, "r.md"))
            with mock.patch.object(cs, "_start_awanfs", side_effect=fake_start_awanfs), \
                    mock.patch.object(cs, "measure_server_matrix_for_cores", side_effect=fake_measure), \
                    mock.patch.object(cs, "write_matrix_charts", return_value=[]), \
                    mock.patch.object(cs, "prefill_cache_check", return_value=None), \
                    redirect_stdout(io.StringIO()):
                rc = cs._run_matrix_mode(a, "cmd", [1], 4, d, "/a/awanfs", None, None, None, None, None)
            self.assertEqual(rc, 0)
            with open(a.output) as f:
                md = f.read()
        self.assertEqual(measured, ["AwanFS", cs.BUILD_B, cs.BUILD_B, "AwanFS"])
        self.assertEqual(started, ["/a/awanfs", "/b/awanfs", "/b/awanfs", "/a/awanfs"])
        self.assertIn("## Build A against build B", md)
        self.assertIn("| seq-write | 4 KiB | 1 | 16 | 1,000 | 1,100 | +10.0% | 2.00 | 2.00 | 100.0% | 100.0% |", md)
        self.assertEqual(sum(1 for l in md.splitlines() if l.startswith("- **Machine:**")), 1)

    def test_b_needs_awanfs_in_the_servers(self):
        with tempfile.TemporaryDirectory() as d:
            a = self._args(servers="MinIO", output=os.path.join(d, "r.md"))
            with mock.patch.object(cs, "prefill_cache_check", return_value=None):
                with self.assertRaises(ValueError) as ctx:
                    cs._run_matrix_mode(a, "cmd", [1], 4, d, "/a", None, None, None, None, None)
            self.assertIn("--server-bin-b", str(ctx.exception))

    def test_sendfile_ab_helpers_and_build_a_only_flag(self):
        self.assertEqual(cs._warp_objects_for_size(1 * cs.MIB, 16), 256)
        self.assertEqual(cs._warp_objects_for_size(16 * cs.MIB, 1), 8)
        self.assertEqual(cs._warp_objects_for_size(16 * cs.MIB, 64), 16)
        self.assertEqual(cs._warp_objects_for_size(64 * cs.MIB, 64), 4)

        seen = []

        def fake_start_awanfs(server_bin, n_cores, data_root, **kw):
            seen.append((server_bin, kw.get("sendfile_min")))
            return None, 9000, data_root, ""

        with tempfile.TemporaryDirectory() as d:
            a = self._args(
                servers="AwanFS",
                output=os.path.join(d, "r.md"),
                awanfs_sendfile_min="5MiB",
                runs=1,
            )
            with mock.patch.object(cs, "prefill_cache_check", return_value=None), \
                 mock.patch.object(cs, "_start_awanfs", side_effect=fake_start_awanfs), \
                 mock.patch.object(cs, "measure_server_matrix_for_cores", side_effect=lambda **kw: (
                     kw["starter"](),
                     {("seq-write", 4 * cs.KIB, 16): cs.PointResult(
                         ops_per_sec=100.0, mib_per_sec=1600.0 if kw["server_name"] == "AwanFS" else 800.0,
                         p50_ms=1.0, p99_ms=2.0, cpu_pct=40.0, rss_mib=128.0,
                         sendfile_hits=50.0 if kw["server_name"] == "AwanFS" else 0.0,
                         sendfile_mib=800.0 if kw["server_name"] == "AwanFS" else 0.0,
                     )},
                 )[1]):
                rc = cs._run_matrix_mode(a, "cmd", [1], 4, d, "/a/awanfs", None, None, None, None, None)
            self.assertEqual(rc, 0)
            with open(os.path.join(d, "r.md"), encoding="utf-8") as fh:
                md = fh.read()
        self.assertEqual(seen, [("/a/awanfs", "5MiB"), ("/b/awanfs", None)])
        self.assertIn("Sendfile Counters (#767)", md)
        self.assertIn("+100.0%", md)
        self.assertIn("| 50 | 800.0 | 0 |", md)


class ScalingAndCpuTests(unittest.TestCase):
    def test_scaling_is_largest_n_over_1_core(self):
        pts = {
            1: cs.PointResult(ops_per_sec=10000.0, p50_ms=1.0, p99_ms=2.0),
            2: cs.PointResult(ops_per_sec=18000.0, p50_ms=1.1, p99_ms=2.2),
            4: cs.PointResult(ops_per_sec=35000.0, p50_ms=1.2, p99_ms=2.5),
        }
        self.assertAlmostEqual(cs.compute_scaling(pts, [1, 2, 4]), 3.5)

    def test_scaling_is_none_when_endpoint_unmeasured(self):
        pts = {
            1: cs.PointResult(reason="failed to start"),
            4: cs.PointResult(ops_per_sec=35000.0, p50_ms=1.2, p99_ms=2.5),
        }
        self.assertIsNone(cs.compute_scaling(pts, [1, 4]))

    def test_cpu_percent_and_ops_per_busy_core(self):
        pct = cs.cpu_percent((1.0, 0.5), (4.0, 2.0), wall_sec=3.0)
        # delta = (4.0 + 2.0) - (1.0 + 0.5) = 4.5 s over 3.0 s = 150.0% (1.5 cores busy)
        self.assertAlmostEqual(pct, 150.0)
        self.assertAlmostEqual(cs.ops_per_busy_core(15000.0, pct), 10000.0)

    def test_process_cpu_times_total_includes_children(self):
        class FakeChild:
            def cpu_times(self):
                return types.SimpleNamespace(user=0.4, system=0.1)

        class FakeProc:
            def __init__(self, pid):
                pass

            def cpu_times(self):
                return types.SimpleNamespace(user=2.0, system=0.5)

            def children(self, recursive=True):
                return [FakeChild()]

        fake_psutil = types.SimpleNamespace(Process=FakeProc, NoSuchProcess=Exception, AccessDenied=Exception)
        with mock.patch.dict(sys.modules, {"psutil": fake_psutil}):
            u, s = cs.process_cpu_times_total(999)
        self.assertAlmostEqual(u, 2.4)
        self.assertAlmostEqual(s, 0.6)

    def test_alternating_order_and_median_aggregation(self):
        self.assertEqual(cs.server_order_for_run(0, ["AwanFS", "MinIO", "RustFS"]), ["AwanFS", "MinIO", "RustFS"])
        self.assertEqual(cs.server_order_for_run(1, ["AwanFS", "MinIO", "RustFS"]), ["RustFS", "MinIO", "AwanFS"])
        agg = cs.aggregate_runs([
            cs.PointResult(ops_per_sec=1000.0, p50_ms=2.0, p99_ms=5.0, cpu_pct=80.0, ops_per_busy_core=1250.0),
            cs.PointResult(ops_per_sec=2000.0, p50_ms=1.0, p99_ms=3.0, cpu_pct=120.0, ops_per_busy_core=1666.7),
        ])
        self.assertAlmostEqual(agg.ops_per_sec, 1500.0)
        self.assertAlmostEqual(agg.p50_ms, 1.5)
        self.assertAlmostEqual(agg.cpu_pct, 100.0)


class FailureAndReportTests(unittest.TestCase):
    def test_failed_server_start_yields_not_measured_with_reason(self):
        def broken_starter():
            raise RuntimeError("exit code 1: address in use")

        res = cs.measure_server_for_cores(
            server_name="RustFS",
            starter=broken_starter,
            n_cores=1,
            cli_cores=[1, 2, 3],
            shares_cores=False,
            duration_sec=0.1,
        )
        for wkey, _label, _mode, _sz in cs.WORKLOADS:
            self.assertFalse(res[wkey].measured)
            self.assertIn("address in use", res[wkey].reason)

    def test_report_starts_with_command_and_shows_unmeasured_and_sharing(self):
        cores, results = _sample_results()
        cmd = "python benchmarks/core_scaling.py --cores 1,2,4 --runs 2 --duration 3"
        md = cs.render_report(
            cmd=cmd,
            cores=cores,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=3.0,
            max_put_ops={4096: 12000.0, 65536: 8000.0},
            chart_paths=[],
        )
        self.assertTrue(md.startswith(f"Command: `{cmd}`\n"))
        self.assertIn("shares cores", md.lower())
        self.assertIn("| PUT 4 KiB | 4 KiB | RustFS | not measured (rustfs binary not found) |", md)
        self.assertIn("3.50x", md)


class ChartTests(unittest.TestCase):
    def test_chart_writer_four_panels_log2_styles_max_line_and_nan_gap(self):
        cores, results = _sample_results()
        max_put = {4096: 15000.0, 65536: 9000.0}

        try:
            import matplotlib  # noqa: F401
            has_mpl = True
        except ImportError:
            has_mpl = False

        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = os.path.join(tmpdir, "core_scaling.md")
            if has_mpl:
                import matplotlib
                matplotlib.use("Agg")
                import matplotlib.pyplot as plt
                captured_figs = []
                orig_subplots = plt.subplots

                def spy_subplots(*args, **kwargs):
                    fig, axes = orig_subplots(*args, **kwargs)
                    captured_figs.append((fig, list(axes)))
                    return fig, axes

                with mock.patch.object(plt, "subplots", side_effect=spy_subplots):
                    written = cs.write_charts(results, cores, report_path, max_put_ops=max_put)
            else:
                mpl_mod, plt_mod, created_figs, _ = _make_fake_matplotlib()
                with mock.patch.dict(sys.modules, {"matplotlib": mpl_mod, "matplotlib.pyplot": plt_mod}):
                    written = cs.write_charts(results, cores, report_path, max_put_ops=max_put)
                captured_figs = [(f, f.axes) for f in created_figs]

            # 4 workload figures + 1 ops/s per busy core figure = 5 figures -> 10 files (PNG + SVG)
            self.assertEqual(len(captured_figs), 5)
            self.assertEqual(len(written), 10)
            for p in written:
                self.assertTrue(os.path.isfile(p), f"missing chart {p}")
                self.assertGreater(os.path.getsize(p), 0)
                self.assertEqual(os.path.dirname(p), tmpdir)

            # Check PUT 4 KiB (figure 0) and GET 4 KiB (figure 2)
            put4k_fig, put4k_axes = captured_figs[0]
            self.assertEqual(len(put4k_axes), 4)
            expected_ylabels = ["K ops/s", "CPU usage (%)", "P50 latency (ms)", "P99 latency (ms)"]
            for ax, expected_y in zip(put4k_axes, expected_ylabels):
                self.assertEqual(ax.get_xscale(), "log")
                self.assertEqual(ax.get_ylabel(), expected_y)

            # Panel (a) on PUT 4 KiB has 5 server lines + 1 MAX line
            panel_a_labels = [ln.get_label() for ln in put4k_axes[0].lines]
            for srv in cs.SERVERS:
                self.assertIn(srv, panel_a_labels)
            self.assertIn("MAX", panel_a_labels)

            # RustFS failed -> all NaN in chart, never 0
            rustfs_line = next(ln for ln in put4k_axes[0].lines if ln.get_label() == "RustFS")
            self.assertTrue(all(math.isnan(float(y)) for y in rustfs_line.get_ydata()))

            # Line styles + markers differ per server, not by color alone
            server_styles = {
                ln.get_label(): (ln.get_linestyle(), ln.get_marker())
                for ln in put4k_axes[0].lines
                if ln.get_label() in cs.SERVERS
            }
            self.assertEqual(len(set(server_styles.values())), 5)

            # GET 4 KiB panel (a) has NO MAX line
            _get4k_fig, get4k_axes = captured_figs[2]
            get_labels = [ln.get_label() for ln in get4k_axes[0].lines]
            self.assertNotIn("MAX", get_labels)

            # 5th figure: ops/s per busy core
            _eff_fig, eff_axes = captured_figs[4]
            self.assertTrue(any("busy core" in ax.get_ylabel().lower() for ax in eff_axes))


def _flatten_axes(axes):
    if isinstance(axes, (list, tuple)):
        out = []
        for item in axes:
            out.extend(_flatten_axes(item))
        return out
    try:
        return list(axes.flat)
    except AttributeError:
        return [axes]


def _sample_matrix_results():
    patterns = ["seq-write", "rand-write", "seq-read", "rand-read"]
    sizes = [4096, 1048576]
    cores = [1, 2, 4]
    concs = [1, 4, 16, 64, 256]
    # results[pattern][size][srv][n_cores][conc] -> PointResult
    results = {}
    for p_idx, pat in enumerate(patterns):
        results[pat] = {}
        for s_idx, sz in enumerate(sizes):
            results[pat][sz] = {}
            for srv in cs.SERVERS:
                results[pat][sz][srv] = {}
                for n in cores:
                    results[pat][sz][srv][n] = {}
                    for c in concs:
                        if srv == "RustFS":
                            results[pat][sz][srv][n][c] = cs.PointResult(reason="rustfs binary not found")
                        elif srv == "MinIO" and c == 256:
                            results[pat][sz][srv][n][c] = cs.PointResult(reason="timed out at c=256")
                        else:
                            base = 12000.0 if srv == "AwanFS" else 5000.0
                            if "read" in pat:
                                base *= 1.4
                            if "seq" in pat:
                                base *= 1.15
                            if sz >= 1048576:
                                base /= 8.0
                            ops = base * n * (1.0 + 0.3 * math.log2(c))
                            mib = (ops * sz) / (1024.0 * 1024.0)
                            p50 = max(0.2, 20.0 / n + 0.05 * c)
                            p99 = p50 * 2.5
                            cpu = min(n * 100.0, 45.0 * n + 0.2 * c)
                            results[pat][sz][srv][n][c] = cs.PointResult(
                                ops_per_sec=ops,
                                mib_per_sec=mib,
                                p50_ms=p50,
                                p99_ms=p99,
                                cpu_pct=cpu,
                                ops_per_busy_core=ops / (cpu / 100.0),
                                shares_cores=(n >= 4),
                            )
    return patterns, sizes, cores, concs, results


class PatternAndSizeParsingTests(unittest.TestCase):
    def test_parse_patterns_and_rejects_unknown(self):
        self.assertEqual(
            cs.parse_patterns("seq-write,rand-write,seq-read,rand-read"),
            ["seq-write", "rand-write", "seq-read", "rand-read"],
        )
        with self.assertRaises(ValueError):
            cs.parse_patterns("seq-write,bogus-op")

    def test_parse_sizes_accepts_units_and_raw_bytes(self):
        self.assertEqual(cs.parse_sizes("4KiB,1MiB"), [4096, 1048576])
        self.assertEqual(cs.parse_sizes("4096,1048576"), [4096, 1048576])
        self.assertEqual(cs.parse_size("64MiB"), 64 * 1024 * 1024)

    def test_parse_concurrencies(self):
        self.assertEqual(cs.parse_concurrencies("1,4,16,64,256"), [1, 4, 16, 64, 256])
        with self.assertRaises(ValueError):
            cs.parse_concurrencies("0,4")

    def test_prefill_exceeds_stated_cache_size(self):
        budget_bytes = cs.parse_size("32MiB")  # #423: a budget given by name; the default passes none
        cache_bytes = cs.stated_cache_bytes(budget_bytes)
        prefill_bytes = cs.parse_size(cs.DEFAULT_PREFILL_SIZE)
        self.assertGreater(prefill_bytes, cache_bytes)
        cs.validate_prefill_exceeds_cache(prefill_bytes, cache_bytes)
        with self.assertRaises(ValueError):
            cs.validate_prefill_exceeds_cache(cache_bytes, cache_bytes)
        with self.assertRaises(ValueError):
            cs.validate_prefill_exceeds_cache(cache_bytes - 1024, cache_bytes)


class WorkflowFastFlagTests(unittest.TestCase):
    def test_every_bench_scaling_job_passes_compare_fast(self):
        # #419 (owner, 2026-11-26): AwanFS --durability fast runs on every bench-scaling run,
        # the self-hosted job's included. Each step that runs core_scaling.py for a benchmark
        # (not the client ceiling probe) passes --compare-fast.
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".github", "workflows", "bench-scaling.yml")
        with open(path, encoding="utf-8") as fh:
            text = fh.read()
        steps = re.split(r"\n\s*- name: ", text)
        runs = [s for s in steps if "benchmarks/core_scaling.py" in s and "--ceiling-probe" not in s
                and "test_core_scaling" not in s]
        self.assertGreaterEqual(len(runs), 2, "the hosted and the self-hosted benchmark steps")
        for step in runs:
            self.assertIn("--compare-fast", step, step.splitlines()[0])


class DefaultMemoryBudgetTests(unittest.TestCase):
    """#423 (owner, 2026-11-26): AwanFS runs at its own default memory budget, like every other
    server, on the same 48 MiB prefill."""

    def test_the_default_passes_no_memory_budget_and_skips_the_cache_check(self):
        self.assertEqual(cs.DEFAULT_MEMORY_BUDGET, "")
        self.assertIsNone(cs.prefill_cache_check("", cs.DEFAULT_PREFILL_SIZE))
        # A budget given by name still needs a prefill above its cache half.
        self.assertEqual(cs.prefill_cache_check("32MiB", "48MiB"), 16 * 1024 * 1024)
        with self.assertRaises(ValueError):
            cs.prefill_cache_check("128MiB", "48MiB")

    def test_the_matrix_report_names_the_default_budget(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix",
            patterns=patterns, sizes=sizes, cores=cores, concurrencies=concs, results=results,
            total_cores=16, runs=2, duration_sec=2.0, seed=42, memory_budget="",
            prefill_bytes=48 * 1024 * 1024, chart_paths=[],
        )
        self.assertIn("AwanFS at its default `--memory-budget`", md)
        self.assertNotIn("--memory-budget 0", md)


class WorkloadSequenceTests(unittest.TestCase):
    def test_sequential_write_keys_strictly_increasing_and_whole_object(self):
        for sz in (4096, 1048576):
            reqs = cs.generate_request_sequence(
                pattern="seq-write",
                size=sz,
                count=5,
                seed=42,
                prefill_count=100,
                large_obj_size=16 * 1024 * 1024,
            )
            self.assertEqual([r.key for r in reqs], ["seq/000000", "seq/000001", "seq/000002", "seq/000003", "seq/000004"])
            self.assertTrue(all(r.method == "PUT" and r.range_start is None for r in reqs))

    def test_sequential_read_4k_key_order_and_1m_increasing_range_offsets(self):
        reqs_4k = cs.generate_request_sequence(
            pattern="seq-read",
            size=4096,
            count=5,
            seed=42,
            prefill_count=3,
            large_obj_size=16 * 1024 * 1024,
        )
        self.assertEqual(
            [r.key for r in reqs_4k],
            ["prefill_4k/000000", "prefill_4k/000001", "prefill_4k/000002", "prefill_4k/000000", "prefill_4k/000001"],
        )
        self.assertTrue(all(r.method == "GET" and r.range_start is None for r in reqs_4k))

        large_sz = 4 * 1024 * 1024
        reqs_1m = cs.generate_request_sequence(
            pattern="seq-read",
            size=1048576,
            count=6,
            seed=42,
            prefill_count=3,
            large_obj_size=large_sz,
        )
        self.assertEqual(len({r.key for r in reqs_1m}), 1)
        offsets = [(r.range_start, r.range_end) for r in reqs_1m]
        self.assertEqual(
            offsets,
            [
                (0, 1048575),
                (1048576, 2097151),
                (2097152, 3145727),
                (3145728, 4194303),
                (0, 1048575),
                (1048576, 2097151),
            ],
        )
        for s, e in offsets:
            self.assertGreaterEqual(s, 0)
            self.assertLess(e, large_sz)
            self.assertEqual(e - s + 1, 1048576)

    def test_seeded_random_keys_repeat_and_differ_and_ranges_inside_object(self):
        large_sz = 16 * 1024 * 1024
        for pat, sz in [("rand-write", 4096), ("rand-write", 1048576), ("rand-read", 4096), ("rand-read", 1048576)]:
            a = cs.generate_request_sequence(pat, sz, count=20, seed=1234, prefill_count=512, large_obj_size=large_sz)
            b = cs.generate_request_sequence(pat, sz, count=20, seed=1234, prefill_count=512, large_obj_size=large_sz)
            c = cs.generate_request_sequence(pat, sz, count=20, seed=5678, prefill_count=512, large_obj_size=large_sz)
            self.assertEqual(a, b, f"{pat} {sz}: same seed must repeat")
            self.assertNotEqual(a, c, f"{pat} {sz}: different seed must differ")

        rand_1m = cs.generate_request_sequence("rand-read", 1048576, count=50, seed=99, prefill_count=512, large_obj_size=large_sz)
        for r in rand_1m:
            self.assertEqual(r.method, "GET")
            self.assertIsNotNone(r.range_start)
            self.assertIsNotNone(r.range_end)
            self.assertGreaterEqual(r.range_start, 0)
            self.assertLess(r.range_end, large_sz)
            self.assertEqual(r.range_end - r.range_start + 1, 4096)

    def test_deterministic_prefill_bytes_repeat_for_same_seed(self):
        b1 = cs.deterministic_bytes(4096, seed=42)
        b2 = cs.deterministic_bytes(4096, seed=42)
        b3 = cs.deterministic_bytes(4096, seed=43)
        self.assertEqual(len(b1), 4096)
        self.assertEqual(b1, b2)
        self.assertNotEqual(b1, b3)

    def test_small_read_specs_use_size_specific_prefill_prefix(self):
        small_sizes = (1024, 4096, 8192, 65536)
        for pat in ("seq-read", "rand-read"):
            prefixes = set()
            for sz in small_sizes:
                reqs = cs.generate_request_sequence(
                    pattern=pat,
                    size=sz,
                    count=8,
                    seed=42,
                    prefill_count=16,
                    large_obj_size=16 * cs.MIB,
                )
                expected_prefix = f"prefill_{sz // cs.KIB}k"
                for r in reqs:
                    self.assertEqual(r.method, "GET")
                    self.assertIsNone(r.range_start)
                    self.assertIsNone(r.range_end)
                    self.assertTrue(
                        r.key.startswith(f"{expected_prefix}/"),
                        f"{pat} size={sz} read unexpected key {r.key!r}, expected prefix {expected_prefix}/",
                    )
                prefixes.add(reqs[0].key.split("/")[0])
            self.assertEqual(len(prefixes), len(small_sizes))


class MatrixReportTests(unittest.TestCase):
    def test_matrix_report_command_seed_cache_prefill_and_unmeasured(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        cmd = "python benchmarks/core_scaling.py --pattern seq-write,rand-write,seq-read,rand-read --sizes 4KiB,1MiB --concurrencies 1,4,16,64,256 --seed 42"
        md = cs.render_matrix_report(
            cmd=cmd,
            patterns=patterns,
            sizes=sizes,
            cores=cores,
            concurrencies=concs,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="64MiB",
            prefill_bytes=80 * 1024 * 1024,
            chart_paths=[],
        )
        self.assertTrue(md.startswith(f"Command: `{cmd}`\n"))
        self.assertIn("seed = `42`", md)
        self.assertIn("64 MiB", md)
        self.assertIn("80 MiB", md)
        self.assertIn("| Server | Pattern | Size | Cores | Concurrency | ops/s | MiB/s | P50 (ms) | P99 (ms) | CPU % |", md)
        self.assertIn("| RustFS | seq-write | 4 KiB | 1 | 1 | not measured (rustfs binary not found) |", md)
        self.assertIn("| MinIO | seq-write | 4 KiB | 1 | 256 | not measured (timed out at c=256) |", md)
        self.assertNotIn("| RustFS | seq-write | 4 KiB | 1 | 1 | 0 ", md)

    def test_aggregate_runs_computes_mib_per_sec_median(self):
        agg = cs.aggregate_runs([
            cs.PointResult(ops_per_sec=1000.0, mib_per_sec=4.0, p50_ms=2.0, p99_ms=5.0, cpu_pct=80.0),
            cs.PointResult(ops_per_sec=2000.0, mib_per_sec=8.0, p50_ms=1.0, p99_ms=3.0, cpu_pct=120.0),
        ])
        self.assertAlmostEqual(agg.mib_per_sec, 6.0)

    def test_large_rand_read_row_labels_range_length(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix",
            patterns=patterns,
            sizes=sizes,
            cores=cores,
            concurrencies=concs,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * cs.MIB,
            chart_paths=[],
        )
        self.assertIn("| AwanFS | rand-read | 1 MiB (4 KiB range) | 1 | 1 |", md)
        self.assertNotIn("| AwanFS | rand-read | 1 MiB | 1 | 1 |", md)
        self.assertIn("| AwanFS | seq-read | 1 MiB | 1 | 1 |", md)
        self.assertIn("| AwanFS | rand-read | 4 KiB | 1 | 1 |", md)

        small_md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix --pattern rand-read --sizes 1KiB,8KiB,64KiB",
            patterns=["rand-read"],
            sizes=[1024, 8192, 65536],
            cores=[1],
            concurrencies=[1],
            results={"rand-read": {sz: {"AwanFS": {1: {1: cs.PointResult(ops_per_sec=100.0, mib_per_sec=100.0 * sz / cs.MIB, p50_ms=1.0, p99_ms=2.0, cpu_pct=10.0)}}, "MinIO": {1: {1: cs.PointResult(reason="missing")}}, "RustFS": {1: {1: cs.PointResult(reason="missing")}}} for sz in (1024, 8192, 65536)}},
            total_cores=4,
            runs=1,
            duration_sec=1.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * cs.MIB,
            chart_paths=[],
        )
        self.assertIn("49,152 x 1 KiB", small_md)
        self.assertIn("6,144 x 8 KiB", small_md)
        self.assertIn("768 x 64 KiB", small_md)
        self.assertNotIn(" 4 KiB objects", small_md)


class MatrixChartTests(unittest.TestCase):
    def test_matrix_charts_panels_axes_shared_ylim_heatmaps_summary_and_gaps(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        try:
            import matplotlib  # noqa: F401
            has_mpl = True
        except ImportError:
            has_mpl = False

        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = os.path.join(tmpdir, "report.md")
            if has_mpl:
                import matplotlib
                matplotlib.use("Agg")
                import matplotlib.pyplot as plt
                captured_figs = []
                orig_subplots = plt.subplots

                def spy_subplots(*args, **kwargs):
                    fig, axes = orig_subplots(*args, **kwargs)
                    captured_figs.append((fig, _flatten_axes(axes)))
                    return fig, axes

                with mock.patch.object(plt, "subplots", side_effect=spy_subplots):
                    written = cs.write_matrix_charts(results, patterns, sizes, cores, concs, report_path)
            else:
                mpl_mod, plt_mod, created_figs, _ = _make_fake_matplotlib()
                with mock.patch.dict(sys.modules, {"matplotlib": mpl_mod, "matplotlib.pyplot": plt_mod}):
                    written = cs.write_matrix_charts(results, patterns, sizes, cores, concs, report_path)
                captured_figs = [(f, list(f.axes)) for f in created_figs]

            # 8 core-scaling figs + 8 concurrency-sweep figs + 5 heatmap figs + 1 summary fig = 22 figures -> 44 files
            self.assertEqual(len(captured_figs), 22)
            self.assertEqual(len(written), 44)
            for p in written:
                self.assertTrue(os.path.isfile(p), f"missing chart {p}")
                self.assertGreater(os.path.getsize(p), 0)

            # 1) Core-scaling figure (first 8): 4 panels, log2 x-axis, distinct server styles, RustFS is NaN
            core_fig, core_axes = captured_figs[0]
            self.assertEqual(len(core_axes), 4)
            self.assertEqual(
                [ax.get_ylabel() for ax in core_axes],
                ["K ops/s", "CPU usage (%)", "P50 latency (ms)", "P99 latency (ms)"],
            )
            for ax in core_axes:
                self.assertEqual(ax.get_xscale(), "log")
            rustfs_line = next(ln for ln in core_axes[0].lines if ln.get_label() == "RustFS")
            self.assertTrue(all(math.isnan(float(y)) for y in rustfs_line.get_ydata()))
            styles = {
                ln.get_label(): (ln.get_linestyle(), ln.get_marker())
                for ln in core_axes[0].lines
                if ln.get_label() in cs.SERVERS
            }
            self.assertEqual(len(set(styles.values())), 5)

            # 2) Concurrency sweep figure (figs 8..15): 2 rows x 5 servers, log2 x, same y scale across servers, c=256 MinIO gap
            conc_fig, conc_axes = captured_figs[8]
            n_srv = len(cs.SERVERS)
            self.assertEqual(len(conc_axes), 2 * n_srv)
            for ax in conc_axes:
                self.assertEqual(ax.get_xscale(), "log")
            ops_ylims = [conc_axes[i].get_ylim() for i in range(n_srv)]
            p99_ylims = [conc_axes[i].get_ylim() for i in range(n_srv, 2 * n_srv)]
            self.assertEqual(len(set(ops_ylims)), 1, f"ops/s ylims differ across servers: {ops_ylims}")
            self.assertEqual(len(set(p99_ylims)), 1, f"P99 ylims differ across servers: {p99_ylims}")
            minio_ops_lines = conc_axes[1].lines
            self.assertEqual(len(minio_ops_lines), len(cores))
            self.assertTrue(math.isnan(float(minio_ops_lines[0].get_ydata()[-1])))

            # 3) Heatmaps per server at 4 KiB (figs 16..20): 4 panels (one per pattern), MinIO c=256 is NaN
            minio_hm_fig, minio_hm_axes = captured_figs[17]
            self.assertEqual(len(minio_hm_axes), 4)
            for ax in minio_hm_axes:
                self.assertEqual(len(ax.images), 1)
                img_data = ax.images[0].get_array() if hasattr(ax.images[0], "get_array") else ax.images[0].data
                self.assertEqual(len(img_data), len(cores))
                self.assertEqual(len(img_data[0]), len(concs))
                self.assertTrue(math.isnan(float(img_data[0][-1])))

            # 4) Summary figure (fig 21): grouped bars per server at 4 cores, c=64, RustFS is NaN (never 0)
            sum_fig, sum_axes = captured_figs[21]
            self.assertEqual(len(sum_axes), len(sizes))
            if not has_mpl:
                rustfs_bar = next(b for b in sum_axes[0].bars if b["label"] == "RustFS")
                self.assertTrue(all(math.isnan(float(h)) for h in rustfs_bar["height"]))


class MatrixExecutionTests(unittest.TestCase):
    def test_failed_matrix_server_start_yields_not_measured_with_reason(self):
        def broken_starter():
            raise RuntimeError("exit code 1: address in use")

        res = cs.measure_server_matrix_for_cores(
            server_name="RustFS",
            starter=broken_starter,
            n_cores=1,
            cli_cores=[1],
            shares_cores=False,
            patterns=["seq-write", "rand-read"],
            sizes=[4096],
            concurrencies=[1, 4],
            duration_sec=0.05,
            seed=42,
            prefill_bytes=16384,
        )
        self.assertEqual(len(res), 4)
        for pt in res.values():
            self.assertFalse(pt.measured)
            self.assertIn("address in use", pt.reason)

    def test_live_http_prefill_and_patterns_against_stub_s3_server(self):
        import threading
        import subprocess

        with tempfile.TemporaryDirectory() as tmpdir:
            cs.rwb.BaselineFileS3Handler.storage_root = tmpdir
            port = cs.rwb.get_free_port()
            httpd = cs.rwb.ThreadedHTTPServer(("127.0.0.1", port), cs.rwb.BaselineFileS3Handler)
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            os.makedirs(os.path.join(tmpdir, cs.BUCKET), exist_ok=True)
            try:
                prefill_bytes = 2 * cs.MIB
                patterns = ["seq-write", "rand-write", "seq-read", "rand-read"]
                sizes = [4 * cs.KIB, cs.MIB]
                err = cs._prefill_server("127.0.0.1", port, cs.BUCKET, seed=42, prefill_bytes=prefill_bytes,
                                         patterns=patterns, sizes=sizes, timeout_sec=20.0)
                self.assertIsNone(err)
                # Verify deterministic prefill file exists on disk
                large_path = os.path.join(tmpdir, cs.BUCKET, "prefill_large", "seq_obj.bin")
                self.assertTrue(os.path.isfile(large_path))
                self.assertEqual(os.path.getsize(large_path), prefill_bytes)

                for pat in patterns:
                    for sz in sizes:
                        pt = cs._run_pattern_phase_with_cpu(
                            "127.0.0.1", port, cs.BUCKET, pat, sz, concurrency=2, duration_sec=0.08,
                            seed=42, prefill_bytes=prefill_bytes, server_pid=os.getpid(), shares_cores=True,
                        )
                        self.assertTrue(pt.measured, f"{pat} {sz} failed: {pt.reason}")
                        self.assertGreater(pt.ops_per_sec, 0.0)
                        self.assertGreater(pt.mib_per_sec, 0.0)
            finally:
                httpd.shutdown()
                httpd.server_close()

    def test_prefill_writes_one_read_set_per_small_size_and_reads_match_size(self):
        import threading

        with tempfile.TemporaryDirectory() as tmpdir:
            cs.rwb.BaselineFileS3Handler.storage_root = tmpdir
            port = cs.rwb.get_free_port()
            httpd = cs.rwb.ThreadedHTTPServer(("127.0.0.1", port), cs.rwb.BaselineFileS3Handler)
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            os.makedirs(os.path.join(tmpdir, cs.BUCKET), exist_ok=True)
            try:
                prefill_bytes = 256 * cs.KIB
                patterns = ["seq-read", "rand-read"]
                sizes = [1024, 8192, 65536]
                err = cs._prefill_server(
                    "127.0.0.1",
                    port,
                    cs.BUCKET,
                    seed=42,
                    prefill_bytes=prefill_bytes,
                    patterns=patterns,
                    sizes=sizes,
                    timeout_sec=20.0,
                )
                self.assertIsNone(err)
                self.assertFalse(os.path.exists(os.path.join(tmpdir, cs.BUCKET, "prefill_4k")))
                for sz in sizes:
                    prefix = f"prefill_{sz // cs.KIB}k"
                    set_dir = os.path.join(tmpdir, cs.BUCKET, prefix)
                    self.assertTrue(os.path.isdir(set_dir), f"missing prefill read set dir {set_dir}")
                    files = sorted(f for f in os.listdir(set_dir) if not f.endswith(".meta"))
                    expected_count = prefill_bytes // sz
                    self.assertEqual(len(files), expected_count, f"expected {expected_count} objects for {sz} B")
                    self.assertEqual(os.path.getsize(os.path.join(set_dir, files[0])), sz)
                    self.assertEqual(os.path.getsize(os.path.join(set_dir, files[-1])), sz)

                for pat in patterns:
                    for sz in sizes:
                        pt = cs._run_pattern_phase_with_cpu(
                            "127.0.0.1",
                            port,
                            cs.BUCKET,
                            pat,
                            sz,
                            concurrency=2,
                            duration_sec=0.12,
                            seed=42,
                            prefill_bytes=prefill_bytes,
                            server_pid=os.getpid(),
                            shares_cores=True,
                        )
                        self.assertTrue(pt.measured, f"{pat} {sz} failed: {pt.reason}")
                        expected_mib = (pt.ops_per_sec * sz) / float(cs.MIB)
                        rel_err = abs(pt.mib_per_sec - expected_mib) / expected_mib
                        self.assertLessEqual(
                            rel_err,
                            0.01,
                            f"{pat} {sz}: MiB/s={pt.mib_per_sec:.4f} vs ops*size={expected_mib:.4f}",
                        )
            finally:
                httpd.shutdown()
                httpd.server_close()

    def test_whole_object_read_size_mismatch_fails_loudly(self):
        import threading

        with tempfile.TemporaryDirectory() as tmpdir:
            cs.rwb.BaselineFileS3Handler.storage_root = tmpdir
            port = cs.rwb.get_free_port()
            httpd = cs.rwb.ThreadedHTTPServer(("127.0.0.1", port), cs.rwb.BaselineFileS3Handler)
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            os.makedirs(os.path.join(tmpdir, cs.BUCKET, "prefill_64k"), exist_ok=True)
            with open(os.path.join(tmpdir, cs.BUCKET, "prefill_64k", "000000"), "wb") as fh:
                fh.write(b"x" * (4 * cs.KIB))
            try:
                pt = cs._run_pattern_phase_with_cpu(
                    "127.0.0.1",
                    port,
                    cs.BUCKET,
                    "seq-read",
                    65536,
                    concurrency=1,
                    duration_sec=0.05,
                    seed=42,
                    prefill_bytes=65536,
                    server_pid=os.getpid(),
                    shares_cores=True,
                )
                self.assertFalse(pt.measured)
                self.assertIn("4096/65536", pt.reason)
            finally:
                httpd.shutdown()
                httpd.server_close()


class GarageAndSeaweedfsTests(unittest.TestCase):
    def test_five_servers_registered_with_distinct_styles(self):
        self.assertEqual(cs.SERVERS, ("AwanFS", "MinIO", "RustFS", "Garage", "SeaweedFS"))
        styles = {
            (cs.SERVER_STYLES[s]["linestyle"], cs.SERVER_STYLES[s]["marker"])
            for s in cs.SERVERS
        }
        self.assertEqual(len(styles), 5)

    def test_durability_rows_cover_all_five_servers_and_put_sync_semantics(self):
        posix_rows = {srv: (default_cfg, waits_sync, note) for srv, default_cfg, waits_sync, note in cs.server_durability_rows("posix")}
        self.assertEqual(set(posix_rows.keys()), set(cs.SERVERS))
        self.assertEqual(posix_rows["AwanFS"][1], "Yes")
        self.assertEqual(posix_rows["MinIO"][1], "Yes")
        self.assertEqual(posix_rows["RustFS"][1], "Yes")
        self.assertEqual(posix_rows["Garage"][1], "No")
        self.assertEqual(posix_rows["SeaweedFS"][1], "No")
        self.assertIn("metadata_fsync = false", posix_rows["Garage"][0])
        self.assertIn("data_fsync = false", posix_rows["Garage"][0])
        self.assertIn("fsync", posix_rows["SeaweedFS"][0].lower())

        nt_rows = {srv: (default_cfg, waits_sync, note) for srv, default_cfg, waits_sync, note in cs.server_durability_rows("nt")}
        self.assertIn("No", nt_rows["MinIO"][1])

        cores, results = _sample_results()
        md = cs.render_report(
            cmd="python benchmarks/core_scaling.py",
            cores=cores,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
        )
        self.assertIn("## Durability Settings", md)
        self.assertIn("PUT waits for sync?", md)
        for srv in cs.SERVERS:
            self.assertIn(f"| {srv} |", md)

    def test_five_server_matrix_report_includes_durability_and_unmeasured_garage(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        for pat in patterns:
            for sz in sizes:
                for n in cores:
                    for c in concs:
                        results[pat][sz]["Garage"][n][c] = cs.PointResult(
                            reason="garage binary not found (upstream releases Linux binaries only)"
                        )
        md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix",
            patterns=patterns,
            sizes=sizes,
            cores=cores,
            concurrencies=concs,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * cs.MIB,
        )
        self.assertIn("AwanFS vs MinIO vs RustFS vs Garage vs SeaweedFS", md)
        self.assertIn("## Durability Settings", md)
        self.assertIn("| Garage | seq-write | 4 KiB | 1 | 1 | not measured (garage binary not found (upstream releases Linux binaries only)) |", md)
        self.assertIn("| SeaweedFS | seq-write | 4 KiB | 1 | 1 |", md)


    def test_matrix_title_names_only_the_servers_that_ran(self):
        # #439: `--servers AwanFS` wrote "AwanFS vs MinIO vs RustFS vs Garage vs SeaweedFS".
        sizes, cores, concs = [4 * cs.KIB], [1], [1]
        results = {
            "seq-write": {
                4 * cs.KIB: {"AwanFS": {1: {1: cs.PointResult(ops_per_sec=100.0, mib_per_sec=0.4, p50_ms=1.0, p99_ms=2.0)}}}
            }
        }
        md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix --servers AwanFS",
            patterns=["seq-write"],
            sizes=sizes,
            cores=cores,
            concurrencies=concs,
            results=results,
            total_cores=4,
            runs=1,
            duration_sec=1.0,
            seed=42,
            memory_budget="",
            prefill_bytes=0,
            servers=["AwanFS"],
        )
        title = next(l for l in md.splitlines() if l.startswith("# "))
        self.assertTrue(title.startswith("# Pattern & Concurrency Scaling Benchmark: AwanFS ("), title)
        self.assertNotIn("vs MinIO", title)
    def test_garage_config_toml_and_missing_binary_not_measured(self):
        cfg = cs.garage_config_toml("/tmp/meta", "/tmp/data", s3_port=3900, rpc_port=3901, rpc_secret="ab" * 32)
        self.assertIn("replication_factor = 1", cfg)
        self.assertIn('s3_region = "garage"', cfg)
        self.assertIn('api_bind_addr = "127.0.0.1:3900"', cfg)
        self.assertIn('rpc_bind_addr = "127.0.0.1:3901"', cfg)
        self.assertNotIn("metadata_fsync = true", cfg)
        self.assertNotIn("data_fsync = true", cfg)

        with tempfile.TemporaryDirectory() as tmpdir:
            with self.assertRaises(RuntimeError) as ctx:
                cs._start_garage(None, 1, tmpdir)
            self.assertIn("not found", str(ctx.exception).lower())

    def test_seaweedfs_argv_env_and_missing_binary_not_measured(self):
        argv = cs.seaweedfs_mini_argv(
            "/usr/bin/weed",
            "/tmp/sw",
            ports=(8333, 18333, 9333, 19333, 9340, 19340, 8888, 18888, 12535, 22535),
            bucket="core-scaling-bench",
        )
        self.assertEqual(argv[:4], ["/usr/bin/weed", "mini", "-dir", "/tmp/sw"])
        self.assertIn("-s3.port", argv)
        self.assertIn("8333", argv)
        self.assertIn("-bucket", argv)
        self.assertIn("core-scaling-bench", argv)
        self.assertIn("-master.telemetry=false", argv)

        env = cs._seaweedfs_env({"PATH": "/bin", "AWS_ACCESS_KEY_ID": "abc", "AWS_SECRET_ACCESS_KEY": "xyz"})
        self.assertNotIn("AWS_ACCESS_KEY_ID", env)
        self.assertNotIn("AWS_SECRET_ACCESS_KEY", env)

        with tempfile.TemporaryDirectory() as tmpdir:
            with self.assertRaises(RuntimeError) as ctx:
                cs._start_seaweedfs(None, 1, tmpdir)
            self.assertIn("weed binary not found", str(ctx.exception).lower())

    def test_sigv4_signer_signs_requests_for_auth_required_servers(self):
        auth = cs.S3Auth(access_key="GK0123456789abcdef0123456789abcdef", secret_key="ab" * 32, region="garage")
        signer = cs.SigV4Signer(auth)
        hdrs = signer.sign_headers("PUT", "/core-scaling-bench/seq/000000", "127.0.0.1:3900", {"Content-Length": "4096"})
        self.assertIn("Authorization", hdrs)
        self.assertTrue(hdrs["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=GK0123456789abcdef0123456789abcdef/"))
        self.assertIn("SignedHeaders=host;x-amz-content-sha256;x-amz-date", hdrs["Authorization"])
        self.assertEqual(hdrs["x-amz-content-sha256"], "UNSIGNED-PAYLOAD")
        self.assertEqual(hdrs["Host"], "127.0.0.1:3900")

        # Verify against a stub HTTP server that rejects unsigned requests with 403
        import http.server
        import threading

        class AuthRequiredHandler(cs.rwb.BaselineFileS3Handler):
            def _check_auth(self):
                auth_hdr = self.headers.get("Authorization", "")
                if not auth_hdr.startswith("AWS4-HMAC-SHA256 ") or self.headers.get("x-amz-content-sha256") != "UNSIGNED-PAYLOAD":
                    self.send_response(403)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return False
                return True

            def do_PUT(self):
                if self._check_auth():
                    super().do_PUT()

            def do_GET(self):
                if self._check_auth():
                    super().do_GET()

        with tempfile.TemporaryDirectory() as tmpdir:
            AuthRequiredHandler.storage_root = tmpdir
            port = cs.rwb.get_free_port()
            httpd = cs.rwb.ThreadedHTTPServer(("127.0.0.1", port), AuthRequiredHandler)
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            os.makedirs(os.path.join(tmpdir, cs.BUCKET), exist_ok=True)
            try:
                err = cs._prefill_server(
                    "127.0.0.1", port, cs.BUCKET, seed=42, prefill_bytes=16 * cs.KIB,
                    patterns=["seq-write", "seq-read"], sizes=[4 * cs.KIB], timeout_sec=10.0, auth=auth,
                )
                self.assertIsNone(err)
                pt = cs._run_pattern_phase_with_cpu(
                    "127.0.0.1", port, cs.BUCKET, "seq-read", 4 * cs.KIB, concurrency=2, duration_sec=0.06,
                    seed=42, prefill_bytes=16 * cs.KIB, server_pid=os.getpid(), shares_cores=True, auth=auth,
                )
                self.assertTrue(pt.measured, f"signed read phase failed: {pt.reason}")
                self.assertGreater(pt.ops_per_sec, 0.0)
            finally:
                httpd.shutdown()
                httpd.server_close()


class ThreadCpuSamplingTests(unittest.TestCase):
    def test_get_thread_name_linux_proc_comm(self):
        with tempfile.TemporaryDirectory() as proc_root:
            task_dir = os.path.join(proc_root, "123", "task", "456")
            os.makedirs(task_dir, exist_ok=True)
            with open(os.path.join(task_dir, "comm"), "w", encoding="utf-8") as fh:
                fh.write("tokio-runtime-w\n")
            name = cs.get_thread_name(123, 456, platform_name="linux", proc_root=proc_root)
            self.assertEqual(name, "tokio-runtime-w")
            self.assertEqual(cs.get_thread_name(123, 999, platform_name="linux", proc_root=proc_root), "")

    def test_get_thread_name_psutil_attr_and_windows_description(self):
        ps_named = types.SimpleNamespace(id=11, user_time=0.1, system_time=0.0, name="ps-worker")
        self.assertEqual(cs.get_thread_name(1, 11, platform_name="darwin", psutil_thread=ps_named), "ps-worker")

        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes
            import threading

            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            k32.GetCurrentThread.restype = wintypes.HANDLE
            k32.GetCurrentThreadId.restype = wintypes.DWORD
            k32.SetThreadDescription.restype = ctypes.c_long
            k32.SetThreadDescription.argtypes = [wintypes.HANDLE, wintypes.LPCWSTR]

            ready = threading.Event()
            done = threading.Event()
            seen_tid = []

            def worker():
                k32.SetThreadDescription(k32.GetCurrentThread(), "awanfs-test-worker")
                seen_tid.append(int(k32.GetCurrentThreadId()))
                ready.set()
                done.wait(timeout=5.0)

            t = threading.Thread(target=worker, daemon=True)
            t.start()
            self.assertTrue(ready.wait(timeout=5.0))
            try:
                self.assertEqual(
                    cs.get_thread_name(os.getpid(), seen_tid[0], platform_name="win32"),
                    "awanfs-test-worker",
                )
            finally:
                done.set()
                t.join(timeout=5.0)

    def test_collect_thread_samples_handles_deltas_and_mid_phase_exit(self):
        before = {10: (1.0, 0.5, "tokio-worker-0"), 20: (0.2, 0.1, "awanfs-log")}
        last_seen = {
            10: (1.5, 0.7),
            20: (0.2, 0.1),
            30: (0.4, 0.2),
        }
        after = {10: (2.0, 1.0, "tokio-worker-0"), 20: (0.2, 0.1, "awanfs-log")}
        names = {10: "tokio-worker-0", 20: "awanfs-log", 30: "spawn-blocking"}

        samples = cs._collect_thread_samples(before, last_seen, after, names)
        self.assertEqual([s.tid for s in samples], [10, 30, 20])
        self.assertAlmostEqual(samples[0].user_s, 1.0)
        self.assertAlmostEqual(samples[0].system_s, 0.5)
        self.assertAlmostEqual(samples[0].total_s, 1.5)
        self.assertEqual(samples[1].name, "spawn-blocking")
        self.assertAlmostEqual(samples[1].total_s, 0.6)
        self.assertAlmostEqual(samples[2].total_s, 0.0)

    def test_thread_cpu_sampler_polls_psutil_threads(self):
        snapshots = [
            [types.SimpleNamespace(id=100, user_time=0.5, system_time=0.1)],
            [
                types.SimpleNamespace(id=100, user_time=0.9, system_time=0.2),
                types.SimpleNamespace(id=200, user_time=0.3, system_time=0.1),
            ],
            [types.SimpleNamespace(id=100, user_time=1.2, system_time=0.3)],
        ]
        idx = {"n": 0}

        class FakeProc:
            def __init__(self, pid):
                self.pid = pid

            def threads(self):
                i = min(idx["n"], len(snapshots) - 1)
                idx["n"] += 1
                return snapshots[i]

        fake_psutil = types.SimpleNamespace(Process=FakeProc, NoSuchProcess=Exception, AccessDenied=Exception)
        with mock.patch.dict(sys.modules, {"psutil": fake_psutil}), \
             mock.patch.object(cs, "get_thread_name", side_effect=lambda pid, tid, **kw: f"thr-{tid}"):
            sampler = cs.ThreadCpuSampler(999, every=0.01)
            with sampler:
                import time
                time.sleep(0.05)
            samples = sampler.samples()

        by_tid = {s.tid: s for s in samples}
        self.assertIn(100, by_tid)
        self.assertIn(200, by_tid)
        self.assertAlmostEqual(by_tid[100].user_s, 0.7)
        self.assertAlmostEqual(by_tid[100].system_s, 0.2)
        self.assertEqual(by_tid[200].name, "thr-200")
        self.assertAlmostEqual(by_tid[200].total_s, 0.4)

    def test_aggregate_runs_carries_representative_thread_cpu(self):
        t1 = (cs.ThreadCpuSample(tid=101, name="w0", user_s=0.5, system_s=0.1),)
        t2 = (cs.ThreadCpuSample(tid=202, name="w0", user_s=1.0, system_s=0.2),)
        t3 = (cs.ThreadCpuSample(tid=303, name="w0", user_s=0.8, system_s=0.1),)
        agg = cs.aggregate_runs([
            cs.PointResult(ops_per_sec=1000.0, p50_ms=2.0, p99_ms=4.0, cpu_pct=90.0, thread_cpu=t1, wall_sec=2.0),
            cs.PointResult(ops_per_sec=3000.0, p50_ms=1.0, p99_ms=2.0, cpu_pct=110.0, thread_cpu=t2, wall_sec=2.0),
            cs.PointResult(ops_per_sec=2000.0, p50_ms=1.5, p99_ms=3.0, cpu_pct=100.0, thread_cpu=t3, wall_sec=2.1),
        ])
        self.assertAlmostEqual(agg.ops_per_sec, 2000.0)
        self.assertEqual(agg.thread_cpu, t3)
        self.assertAlmostEqual(agg.wall_sec, 2.1)


class DurabilityAndAutoProfileTests(unittest.TestCase):
    def test_start_awanfs_passes_durability_and_validates(self):
        spawned_argvs = []

        class FakeProc:
            pid = 4242

            def poll(self):
                return None

            def terminate(self):
                pass

            def wait(self, timeout=None):
                return 0

        class FakeResp:
            status = 200

            def read(self):
                return b""

        class FakeConn:
            def __init__(self, *args, **kwargs):
                pass

            def request(self, *args, **kwargs):
                pass

            def getresponse(self):
                return FakeResp()

            def close(self):
                pass

        with tempfile.TemporaryDirectory() as tmpdir:
            fake_bin = os.path.join(tmpdir, "awanfs")
            with open(fake_bin, "wb") as fh:
                fh.write(b"bin")
            with mock.patch.object(cs, "_spawn_pinned", side_effect=lambda argv, n, lp: spawned_argvs.append(list(argv)) or FakeProc()), \
                 mock.patch.object(cs, "_wait_port", return_value=None), \
                 mock.patch.object(cs.http.client, "HTTPConnection", FakeConn):
                proc, _port, data_dir, _log = cs._start_awanfs(fake_bin, 4, tmpdir, durability="fast")
                self.assertEqual(proc.pid, 4242)
                cs.shutil.rmtree(data_dir, ignore_errors=True)

            self.assertEqual(len(spawned_argvs), 1)
            idx = spawned_argvs[0].index("--durability")
            self.assertEqual(spawned_argvs[0][idx + 1], "fast")

            with self.assertRaises(ValueError):
                cs._start_awanfs(fake_bin, 4, tmpdir, durability="bogus")

    def test_the_fast_mode_runs_only_when_asked_for_by_name(self):
        # Every server at its defaults (owner, 2026-11-20): a 16-core run no longer adds an
        # AwanFS --durability fast pass on its own.
        a = type("A", (), {"durability": "group", "profile_threads_cores": "", "compare_fast": None})()
        _, _, fast = cs._resolve_profile_config(a, [1, 2, 4, 8], 16)
        self.assertFalse(fast)
        a.compare_fast = True
        self.assertTrue(cs._resolve_profile_config(a, [1, 2, 4, 8], 16)[2])

    def test_start_rustfs_env_matches_durability_labels(self):
        spawned_envs = []

        class FakeProc:
            pid = 4343

            def poll(self):
                return None

            def terminate(self):
                pass

            def wait(self, timeout=None):
                return 0

        with tempfile.TemporaryDirectory() as tmpdir:
            fake_rustfs = os.path.join(tmpdir, "rustfs")
            fake_mc = os.path.join(tmpdir, "mc")
            for p in (fake_rustfs, fake_mc):
                with open(p, "wb") as fh:
                    fh.write(b"bin")
            with mock.patch.dict(os.environ, {"RUSTFS_DURABILITY_MODE": "strict"}, clear=False), \
                 mock.patch.object(cs, "_spawn_pinned", side_effect=lambda argv, n, lp, env=None: spawned_envs.append(dict(env or {})) or FakeProc()), \
                 mock.patch.object(cs, "_wait_port", return_value=None), \
                 mock.patch.object(cs, "_setup_mc_bucket"), \
                 mock.patch.object(cs.rwb, "anonymous_put_ok", return_value=True):
                _proc, _port, data_dir, _log = cs._start_rustfs(fake_rustfs, fake_mc, 1, tmpdir)
                cs.shutil.rmtree(data_dir, ignore_errors=True)

        self.assertEqual(len(spawned_envs), 1)
        env = spawned_envs[0]
        posix_rows = {srv: (cfg, waits, note) for srv, cfg, waits, note in cs.server_durability_rows("posix")}
        rustfs_cfg, rustfs_waits, rustfs_note = posix_rows["RustFS"]

        cores, results = _sample_results()
        core_md = cs.render_report(
            cmd="python benchmarks/core_scaling.py",
            cores=cores,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
        )
        patterns, sizes, m_cores, concs, m_results = _sample_matrix_results()
        matrix_md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix",
            patterns=patterns,
            sizes=sizes,
            cores=m_cores,
            concurrencies=concs,
            results=m_results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * cs.MIB,
        )
        core_dur = next(ln for ln in core_md.splitlines() if ln.startswith("- **Durability:**"))
        matrix_dur = next(ln for ln in matrix_md.splitlines() if ln.startswith("- **Durability:**"))

        self.assertIsNone(env.get("RUSTFS_DURABILITY_MODE"))
        self.assertEqual(rustfs_waits, "Yes")
        self.assertIn("release defaults", rustfs_cfg)
        self.assertIn("durable", rustfs_cfg)
        self.assertIn("2026-11-21-durability-probe.md", rustfs_note)
        for text in (rustfs_cfg, core_dur, matrix_dur):
            self.assertNotIn("RUSTFS_DURABILITY_MODE=strict", text)
            self.assertIn("release defaults", text)
            self.assertIn("durable", text)
            if text is not rustfs_cfg:
                self.assertIn("2026-11-21-durability-probe.md", text)

    def test_should_auto_profile_put_requires_16_plus_split_client_cores(self):
        self.assertTrue(cs.should_auto_profile_put(16, [1, 2, 4, 8]))
        self.assertFalse(cs.should_auto_profile_put(4, [1, 2, 4]))
        self.assertFalse(cs.should_auto_profile_put(8, [1, 2, 4, 8]))
        self.assertFalse(cs.should_auto_profile_put(16, [1, 2]))

    def test_fetch_verified_binary_and_ensure_minio_binaries(self):
        import hashlib

        payload = b"fake-minio-binary-bytes"
        good_sha = hashlib.sha256(payload).hexdigest()

        class FakeResponse:
            def __init__(self, data):
                self._data = data
                self._pos = 0

            def read(self, n=-1):
                if n < 0:
                    out = self._data[self._pos:]
                    self._pos = len(self._data)
                    return out
                out = self._data[self._pos:self._pos + n]
                self._pos += len(out)
                return out

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        with tempfile.TemporaryDirectory() as tmpdir:
            dest = os.path.join(tmpdir, "minio.exe")
            with mock.patch("urllib.request.urlopen", return_value=FakeResponse(payload)):
                out = cs.fetch_verified_binary("https://example.invalid/minio.exe", good_sha, dest)
            self.assertEqual(out, dest)
            self.assertTrue(os.path.isfile(dest))
            with open(dest, "rb") as fh:
                self.assertEqual(fh.read(), payload)

            bad_dest = os.path.join(tmpdir, "bad.exe")
            with mock.patch("urllib.request.urlopen", return_value=FakeResponse(payload)):
                with self.assertRaises(RuntimeError):
                    cs.fetch_verified_binary("https://example.invalid/bad.exe", "0" * 64, bad_dest)
            self.assertFalse(os.path.exists(bad_dest))

            # ensure_minio_binaries returns existing binaries without calling fetch_verified_binary
            mc_existing = os.path.join(tmpdir, "mc.exe")
            with open(mc_existing, "wb") as fh:
                fh.write(b"mc")
            with mock.patch.object(cs, "fetch_verified_binary", side_effect=AssertionError("should not download")):
                got_m, got_mc = cs.ensure_minio_binaries(dest, mc_existing, auto_fetch=True, dest_dir=tmpdir)
            self.assertEqual((got_m, got_mc), (dest, mc_existing))


class FastAndThreadReportTests(unittest.TestCase):
    def test_report_renders_fast_row_and_per_thread_cpu_table(self):
        cores, results = _sample_results()
        results["put_4k"]["AwanFS"][4] = cs.PointResult(
            ops_per_sec=3500.0, p50_ms=1.8, p99_ms=5.0, cpu_pct=99.5, ops_per_busy_core=3517.6,
            wall_sec=2.0,
            thread_cpu=(
                cs.ThreadCpuSample(tid=1001, name="tokio-runtime-worker", user_s=0.45, system_s=1.40),
                cs.ThreadCpuSample(tid=1002, name="", user_s=0.05, system_s=0.02),
            ),
        )
        fast_results = {
            1: cs.PointResult(ops_per_sec=12000.0, p50_ms=0.8, p99_ms=2.0, cpu_pct=95.0, ops_per_busy_core=12631.6),
            2: cs.PointResult(ops_per_sec=22000.0, p50_ms=0.9, p99_ms=2.1, cpu_pct=190.0, ops_per_busy_core=11578.9),
            4: cs.PointResult(
                ops_per_sec=38000.0, p50_ms=1.0, p99_ms=2.5, cpu_pct=360.0, ops_per_busy_core=10555.6,
                wall_sec=2.0,
                thread_cpu=(
                    cs.ThreadCpuSample(tid=2001, name="tokio-runtime-worker", user_s=1.20, system_s=0.60),
                ),
            ),
        }
        cmd = "python benchmarks/core_scaling.py --cores 1,2,4 --runs 2 --duration 2"
        md = cs.render_report(
            cmd=cmd,
            cores=cores,
            results=results,
            total_cores=16,
            runs=2,
            duration_sec=2.0,
            max_put_ops={4096: 12000.0, 65536: 8000.0},
            chart_paths=[],
            fast_results=fast_results,
        )
        self.assertIn("| PUT 4 KiB | 4 KiB | AwanFS (--durability fast) |", md)
        self.assertIn("360.0%", md)
        self.assertIn("## Per-Thread CPU Breakdown", md)
        self.assertIn("| group | 4 | 1001 | tokio-runtime-worker | 0.450 | 1.400 | 1.850 |", md)
        self.assertIn("| group | 4 | 1002 | (unnamed) | 0.050 | 0.020 | 0.070 |", md)
        self.assertIn("| fast | 4 | 2001 | tokio-runtime-worker | 1.200 | 0.600 | 1.800 |", md)

    def test_workloads_reach_1_mib_and_fast_rows_render_for_every_put_size(self):
        sizes = {(mode, sz) for _k, _l, mode, sz in cs.WORKLOADS}
        self.assertIn(("put", 1024 * cs.KIB), sizes)
        self.assertIn(("get", 1024 * cs.KIB), sizes)
        self.assertEqual([w[0] for w in cs.PUT_WORKLOADS], ["put_4k", "put_64k", "put_1m"])
        self.assertEqual(cs.WORKLOADS[0][0], "put_4k")
        cores, results = _sample_results()
        pt = cs.PointResult(ops_per_sec=900.0, p50_ms=9.0, p99_ms=20.0, cpu_pct=80.0, ops_per_busy_core=1125.0)
        fast = {wk: {n: pt for n in cores} for wk, *_ in cs.PUT_WORKLOADS}
        md = cs.render_report(
            cmd="python benchmarks/core_scaling.py --cores 1,2,4 --compare-fast",
            cores=cores,
            results=results,
            total_cores=16,
            runs=2,
            duration_sec=2.0,
            chart_paths=[],
            fast_results=fast,
        )
        for label in ["PUT 4 KiB", "PUT 64 KiB", "PUT 1 MiB"]:
            self.assertIn(f"| {label} |", md)
            self.assertIn("AwanFS (--durability fast)", md.split(f"| {label} |", 1)[1].split("\n", 1)[0] + md)
        self.assertEqual(md.count("| AwanFS (--durability fast) |"), 3 * 3, "throughput, CPU and client rows per PUT size")
        self.assertIn("| GET 1 MiB |", md)

    def test_matrix_report_renders_fast_row_and_per_thread_cpu_table(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        results["seq-write"][4096]["AwanFS"][4][64] = cs.PointResult(
            ops_per_sec=3500.0, mib_per_sec=13.67, p50_ms=1.8, p99_ms=5.0, cpu_pct=99.5,
            wall_sec=2.0,
            thread_cpu=(cs.ThreadCpuSample(tid=3001, name="tokio-runtime-worker", user_s=0.50, system_s=1.40),),
        )
        fast_matrix = {
            4: {
                64: cs.PointResult(
                    ops_per_sec=38000.0, mib_per_sec=148.44, p50_ms=1.0, p99_ms=2.5, cpu_pct=360.0,
                    wall_sec=2.0,
                    thread_cpu=(cs.ThreadCpuSample(tid=4001, name="tokio-runtime-worker", user_s=1.10, system_s=0.70),),
                )
            }
        }
        cmd = "python benchmarks/core_scaling.py --matrix --cores 1,2,4"
        md = cs.render_matrix_report(
            cmd=cmd,
            patterns=patterns,
            sizes=sizes,
            cores=cores,
            concurrencies=concs,
            results=results,
            total_cores=16,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * 1024 * 1024,
            chart_paths=[],
            fast_results=fast_matrix,
        )
        self.assertIn("| AwanFS (--durability fast) | seq-write | 4 KiB | 4 | 64 |", md)
        self.assertIn("## Per-Thread CPU Breakdown", md)
        self.assertIn("| group | 4 | 3001 | tokio-runtime-worker | 0.500 | 1.400 | 1.900 |", md)
        self.assertIn("| fast | 4 | 4001 | tokio-runtime-worker | 1.100 | 0.700 | 1.800 |", md)

    def test_matrix_report_renders_fast_rows_for_every_put_size(self):
        patterns, sizes, cores, concs, results = _sample_matrix_results()
        pt = cs.PointResult(ops_per_sec=900.0, mib_per_sec=900.0, p50_ms=9.0, p99_ms=20.0, cpu_pct=80.0)
        fast = {sz: {4: {64: pt}} for sz in sizes}
        md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix --compare-fast",
            patterns=patterns,
            sizes=sizes,
            cores=cores,
            concurrencies=concs,
            results=results,
            total_cores=16,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * 1024 * 1024,
            chart_paths=[],
            fast_by_size=fast,
        )
        self.assertIn("| AwanFS (--durability fast) | seq-write | 4 KiB | 4 | 64 |", md)
        self.assertIn("| AwanFS (--durability fast) | seq-write | 1 MiB | 4 | 64 |", md)

    def test_live_stub_phase_captures_thread_cpu_when_enabled(self):
        import threading

        with tempfile.TemporaryDirectory() as tmpdir:
            cs.rwb.BaselineFileS3Handler.storage_root = tmpdir
            port = cs.rwb.get_free_port()
            httpd = cs.rwb.ThreadedHTTPServer(("127.0.0.1", port), cs.rwb.BaselineFileS3Handler)
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            os.makedirs(os.path.join(tmpdir, cs.BUCKET), exist_ok=True)
            try:
                pt = cs._run_phase_with_cpu(
                    "127.0.0.1", port, cs.BUCKET, 4 * cs.KIB, 2, 0.1, "put",
                    os.getpid(), shares_cores=True, profile_threads=True,
                )
                self.assertTrue(pt.measured, pt.reason)
                self.assertIsNotNone(pt.wall_sec)
                self.assertGreater(pt.wall_sec, 0.0)
                try:
                    import psutil  # noqa: F401
                    has_psutil = True
                except ImportError:
                    has_psutil = False
                if has_psutil:
                    self.assertIsNotNone(pt.thread_cpu)
                    self.assertGreater(len(pt.thread_cpu), 0)
                    self.assertTrue(all(s.tid > 0 and s.total_s >= 0.0 for s in pt.thread_cpu))
            finally:
                httpd.shutdown()
                httpd.server_close()


class ClientProcSplitAndPinningTests(unittest.TestCase):
    def test_split_concurrency_distributes_across_active_procs(self):
        self.assertEqual(cs.split_concurrency(16, 4), [4, 4, 4, 4])
        self.assertEqual(cs.split_concurrency(10, 4), [3, 3, 2, 2])
        self.assertEqual(cs.split_concurrency(2, 4), [1, 1])
        self.assertEqual(cs.split_concurrency(1, 4), [1])
        self.assertEqual(cs.split_concurrency(64, 1), [64])
        for conc in (1, 2, 5, 10, 16, 64):
            for procs in (1, 3, 4, 8):
                shares = cs.split_concurrency(conc, procs)
                self.assertEqual(sum(shares), conc)
                self.assertEqual(len(shares), min(conc, procs))
                self.assertTrue(all(s >= 1 for s in shares))
        with self.assertRaises(ValueError):
            cs.split_concurrency(0, 4)
        with self.assertRaises(ValueError):
            cs.split_concurrency(4, 0)

    def test_client_proc_cores_spreads_across_mask_without_leaving_mask(self):
        disjoint = [cs.client_proc_cores(i, 4, [4, 5, 6, 7]) for i in range(4)]
        self.assertEqual(disjoint, [[4], [5], [6], [7]])

        wide = [cs.client_proc_cores(i, 4, [8, 9, 10, 11, 12, 13, 14, 15]) for i in range(4)]
        self.assertEqual(wide, [[8, 9], [10, 11], [12, 13], [14, 15]])

        narrow = [cs.client_proc_cores(i, 4, [1, 2, 3]) for i in range(4)]
        self.assertEqual(set().union(*narrow), {1, 2, 3})
        self.assertTrue(all(set(c).issubset({1, 2, 3}) and len(c) > 0 for c in narrow))

    def test_pinning_command_cores_uses_taskset_on_linux_only(self):
        self.assertEqual(
            cs.pinning_command_cores(["python", "w.py"], [2, 3], "linux"),
            ["taskset", "-c", "2,3", "python", "w.py"],
        )
        self.assertEqual(
            cs.pinning_command_cores(["python", "w.py"], [2, 3], "win32"),
            ["python", "w.py"],
        )

    def test_sum_processes_cpu_times_aggregates_all_pids(self):
        def fake_cpu(pid):
            return {101: (1.2, 0.3), 102: (0.8, 0.2), 103: (2.0, 0.5)}.get(pid, (0.0, 0.0))

        with mock.patch.object(cs, "process_cpu_times_total", side_effect=fake_cpu):
            u, s = cs.sum_processes_cpu_times([101, 102, 103, 101])
        self.assertAlmostEqual(u, 4.0)
        self.assertAlmostEqual(s, 1.0)


class MultiProcWorkerAggregationTests(unittest.TestCase):
    def test_aggregate_worker_results_sums_throughput_pools_latencies_and_client_cpu(self):
        workers = [
            cs.WorkerResult(
                worker_index=0,
                concurrency=4,
                ops=100,
                total_bytes=100 * 4096,
                latencies_ms=tuple([1.0] * 100),
                client_user_s=0.4,
                client_sys_s=0.1,
                wall_sec=2.0,
            ),
            cs.WorkerResult(
                worker_index=1,
                concurrency=4,
                ops=300,
                total_bytes=300 * 4096,
                latencies_ms=tuple([3.0] * 290 + [10.0] * 10),
                client_user_s=0.8,
                client_sys_s=0.2,
                wall_sec=2.0,
            ),
        ]
        pt = cs.aggregate_worker_results(
            workers,
            wall_sec=2.0,
            server_cpu_before=(1.0, 0.5),
            server_cpu_after=(2.0, 1.0),
            client_cores_given=3,
            client_procs=2,
            concurrency=8,
            shares_cores=False,
        )
        self.assertTrue(pt.measured)
        self.assertAlmostEqual(pt.ops_per_sec, 200.0)
        self.assertAlmostEqual(pt.mib_per_sec, (400 * 4096 / float(cs.MIB)) / 2.0)
        self.assertAlmostEqual(pt.p50_ms, 3.0)
        self.assertAlmostEqual(pt.p99_ms, 10.0)
        self.assertAlmostEqual(pt.cpu_pct, 75.0)
        self.assertAlmostEqual(pt.client_cpu_pct, 75.0)
        self.assertEqual(pt.client_cores_given, 3)
        self.assertEqual(pt.client_procs, 2)

        bad_workers = [
            workers[0],
            cs.WorkerResult(
                worker_index=1,
                concurrency=4,
                ops=5,
                total_bytes=20480,
                latencies_ms=(1.0,) * 5,
                errors=3,
                error_notes=(("HTTP 500", 3),),
            ),
        ]
        bad = cs.aggregate_worker_results(bad_workers, wall_sec=2.0, client_cores_given=3, client_procs=2, concurrency=8)
        self.assertFalse(bad.measured)
        self.assertIn("3 failed", bad.reason)
        self.assertIn("HTTP 500 x3", bad.reason)

    def test_pattern_request_source_stride_prevents_key_collisions(self):
        s0 = cs.PatternRequestSource("seq-write", 4096, seed=42, prefill_count=100, large_obj_size=16 * cs.MIB, step_offset=0, step_stride=4)
        s1 = cs.PatternRequestSource("seq-write", 4096, seed=42, prefill_count=100, large_obj_size=16 * cs.MIB, step_offset=1, step_stride=4)
        self.assertEqual([s0.next_request().key for _ in range(3)], ["seq/000000", "seq/000004", "seq/000008"])
        self.assertEqual([s1.next_request().key for _ in range(3)], ["seq/000001", "seq/000005", "seq/000009"])

    def test_live_multiprocess_client_runs_four_procs_against_stub_http_server(self):
        import threading

        with tempfile.TemporaryDirectory() as tmpdir:
            cs.rwb.BaselineFileS3Handler.storage_root = tmpdir
            port = cs.rwb.get_free_port()
            httpd = cs.rwb.ThreadedHTTPServer(("127.0.0.1", port), cs.rwb.BaselineFileS3Handler)
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            os.makedirs(os.path.join(tmpdir, cs.BUCKET), exist_ok=True)
            try:
                cli_cores = list(range(max(1, os.cpu_count() or 1)))
                pt_write = cs._run_pattern_phase_with_cpu(
                    "127.0.0.1",
                    port,
                    cs.BUCKET,
                    "seq-write",
                    4 * cs.KIB,
                    concurrency=8,
                    duration_sec=0.25,
                    seed=42,
                    prefill_bytes=64 * cs.KIB,
                    server_pid=os.getpid(),
                    shares_cores=True,
                    client_procs=4,
                    cli_cores=cli_cores,
                )
                self.assertTrue(pt_write.measured, pt_write.reason)
                self.assertGreater(pt_write.ops_per_sec, 0.0)
                self.assertGreater(pt_write.mib_per_sec, 0.0)
                self.assertIsNotNone(pt_write.client_cpu_pct)
                self.assertEqual(pt_write.client_cores_given, len(cli_cores))
                self.assertEqual(pt_write.client_procs, 4)

                seq_dir = os.path.join(tmpdir, cs.BUCKET, "seq")
                written_keys = [f for f in os.listdir(seq_dir) if not f.endswith(".meta")]
                self.assertGreaterEqual(len(written_keys), 8)
                expected_ops = round(pt_write.ops_per_sec * pt_write.wall_sec)
                self.assertEqual(len(written_keys), expected_ops)

                pt_get = cs._run_phase_with_cpu(
                    "127.0.0.1",
                    port,
                    cs.BUCKET,
                    4 * cs.KIB,
                    concurrency=8,
                    duration_sec=0.2,
                    mode="get",
                    server_pid=os.getpid(),
                    shares_cores=True,
                    client_procs=4,
                    cli_cores=cli_cores,
                )
                self.assertTrue(pt_get.measured, pt_get.reason)
                self.assertGreater(pt_get.ops_per_sec, 0.0)
                self.assertIsNotNone(pt_get.client_cpu_pct)
                self.assertEqual(pt_get.client_cores_given, len(cli_cores))
                self.assertEqual(pt_get.client_procs, 4)
            finally:
                httpd.shutdown()
                httpd.server_close()

    def test_multiprocess_phase_returns_error_point_on_worker_done_timeout(self):
        import socket
        import time

        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        sock.listen(8)
        port = sock.getsockname()[1]
        try:
            t0 = time.perf_counter()
            pt = cs._run_multiprocess_phase(
                shares=[1, 1],
                cli_cores=list(range(max(1, os.cpu_count() or 1))),
                worker_spec_builder=lambda i, _c, _off: {
                    "kind": "fixed",
                    "mode": "get",
                    "host": "127.0.0.1",
                    "port": port,
                    "bucket": cs.BUCKET,
                    "size": 4 * cs.KIB,
                    "duration_sec": 3.0,
                    "validate_get_size": False,
                    "label": f"timeout_test_{i}",
                },
                duration_sec=3.0,
                server_pid=None,
                shares_cores=False,
                done_timeout_sec=0.3,
            )
            elapsed = time.perf_counter() - t0
            self.assertFalse(pt.measured)
            self.assertIn("timed out", (pt.reason or "").lower())
            self.assertLess(elapsed, 15.0)
        finally:
            sock.close()

    def test_http_threads_start_gate_limits_thread_spawn_skew(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            proc, port, _backend = cs.start_trivial_http_server(data_root=tmpdir, get_size=4 * cs.KIB)
            try:
                res = cs._run_http_threads(
                    host="127.0.0.1",
                    port=port,
                    concurrency=256,
                    duration_sec=0.3,
                    size=4 * cs.KIB,
                    request_fn=lambda _wid, _rc: cs.RequestSpec("GET", "/obj"),
                    bucket=None,
                    validate_get_size=False,
                    label="gate_skew",
                )
                self.assertEqual(res.errors, 0, res.error_notes)
                self.assertEqual(res.stuck, 0)
                self.assertGreater(res.ops, 0)
                self.assertLess(res.wall_sec, 1.5)
            finally:
                cs._stop_proc(proc)


class ClientCpuReportAndCapTests(unittest.TestCase):
    def test_client_cap_info_flags_proc_cap_and_core_cap(self):
        proc_capped = cs.PointResult(
            ops_per_sec=4800.0,
            p50_ms=3.0,
            p99_ms=12.0,
            cpu_pct=85.0,
            client_cpu_pct=94.0,
            client_cores_given=12,
            client_procs=1,
            concurrency=64,
            shares_cores=False,
        )
        cores_g, util_g, cap_g = cs.client_cap_info(proc_capped, n_cores=4, total_cores=16, default_client_procs=1)
        self.assertEqual(cores_g, 12)
        self.assertAlmostEqual(util_g, (94.0 / 1200.0) * 100.0, places=2)
        self.assertTrue(cap_g.startswith("yes"), cap_g)

        core_capped = cs.PointResult(
            ops_per_sec=14000.0,
            p50_ms=2.0,
            p99_ms=6.0,
            cpu_pct=90.0,
            client_cpu_pct=185.0,
            client_cores_given=2,
            client_procs=4,
            concurrency=32,
            shares_cores=False,
        )
        cores_c, util_c, cap_c = cs.client_cap_info(core_capped, n_cores=2, total_cores=4, default_client_procs=4)
        self.assertEqual(cores_c, 2)
        self.assertAlmostEqual(util_c, 92.5)
        self.assertTrue(cap_c.startswith("yes"), cap_c)

        uncapped = cs.PointResult(
            ops_per_sec=35000.0,
            p50_ms=1.5,
            p99_ms=4.0,
            cpu_pct=370.0,
            client_cpu_pct=140.0,
            client_cores_given=12,
            client_procs=4,
            concurrency=64,
            shares_cores=False,
        )
        cores_u, util_u, cap_u = cs.client_cap_info(uncapped, n_cores=4, total_cores=16, default_client_procs=4)
        self.assertEqual(cores_u, 12)
        self.assertAlmostEqual(util_u, (140.0 / 1200.0) * 100.0, places=2)
        self.assertEqual(cap_u, "no")

    def test_reports_show_client_cpu_against_cores_without_changing_existing_columns(self):
        cores, results = _sample_results()
        results["put_4k"]["AwanFS"][1] = cs.PointResult(
            ops_per_sec=4800.0,
            p50_ms=3.0,
            p99_ms=10.0,
            cpu_pct=65.0,
            ops_per_busy_core=7384.6,
            client_cpu_pct=95.0,
            client_cores_given=3,
            client_procs=1,
            concurrency=16,
            shares_cores=False,
        )
        results["put_4k"]["AwanFS"][2] = cs.PointResult(
            ops_per_sec=19000.0,
            p50_ms=1.6,
            p99_ms=4.2,
            cpu_pct=180.0,
            ops_per_busy_core=10555.6,
            client_cpu_pct=80.0,
            client_cores_given=2,
            client_procs=4,
            concurrency=32,
            shares_cores=False,
        )
        md = cs.render_report(
            cmd="python benchmarks/core_scaling.py --cores 1,2,4 --client-procs 4",
            cores=cores,
            results=results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
            client_procs=4,
        )
        self.assertIn("| Workload | Size | Server | 1 core | 2 cores | 4 cores | Scaling (4/1) |", md)
        self.assertIn("| Workload | Size | Server | 1 core | 2 cores | 4 cores |", md)
        self.assertIn("## Client CPU Usage", md)
        self.assertIn("95.0% / 3 cores", md)
        self.assertIn("80.0% / 2 cores", md)
        self.assertIn("yes", md.lower())

        patterns, sizes, m_cores, concs, m_results = _sample_matrix_results()
        m_results["seq-write"][4096]["AwanFS"][1][16] = cs.PointResult(
            ops_per_sec=12000.0,
            mib_per_sec=46.88,
            p50_ms=1.2,
            p99_ms=3.5,
            cpu_pct=88.0,
            client_cpu_pct=250.0,
            client_cores_given=3,
            client_procs=4,
            concurrency=16,
            shares_cores=False,
        )
        m_md = cs.render_matrix_report(
            cmd="python benchmarks/core_scaling.py --matrix --client-procs 4",
            patterns=patterns,
            sizes=sizes,
            cores=m_cores,
            concurrencies=concs,
            results=m_results,
            total_cores=4,
            runs=2,
            duration_sec=2.0,
            seed=42,
            memory_budget="32MiB",
            prefill_bytes=48 * cs.MIB,
            client_procs=4,
        )
        self.assertIn("| Server | Pattern | Size | Cores | Concurrency | ops/s | MiB/s | P50 (ms) | P99 (ms) | CPU % |", m_md)
        self.assertIn("## Client CPU Usage", m_md)
        self.assertIn("250.0%", m_md)
        self.assertIn("Client Cores", m_md)


class TrivialHttpAndCeilingProbeTests(unittest.TestCase):
    def test_trivial_http_server_handles_put_and_get_and_ceiling_probe_runs(self):
        import http.client

        with tempfile.TemporaryDirectory() as tmpdir:
            proc, port, backend = cs.start_trivial_http_server(data_root=tmpdir, get_size=4 * cs.KIB)
            try:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
                conn.request("PUT", "/obj", body=b"a" * 4096, headers={"Content-Length": "4096", "Connection": "keep-alive"})
                r1 = conn.getresponse()
                r1.read()
                self.assertEqual(r1.status, 200)

                conn.request("GET", "/obj", headers={"Connection": "keep-alive"})
                r2 = conn.getresponse()
                body = r2.read()
                self.assertEqual(r2.status, 200)
                self.assertEqual(len(body), 4 * cs.KIB)
                conn.close()
            finally:
                cs._stop_proc(proc)
                if backend:
                    pass

            rows = cs.run_ceiling_probe(
                data_root=tmpdir,
                procs_list=(1, 2),
                concurrency=4,
                duration_sec=0.1,
                runs=1,
                size=4 * cs.KIB,
            )
            self.assertEqual(len(rows), 4)
            for row in rows:
                self.assertTrue(row.result.measured, row.result.reason)
                self.assertGreater(row.result.ops_per_sec, 0.0)
                self.assertIsNotNone(row.result.client_cpu_pct)

            md = cs.render_ceiling_report(
                cmd="python benchmarks/core_scaling.py --ceiling-probe --runs 1 --duration 0.1",
                rows=rows,
                procs_list=(1, 2),
                concurrency=4,
                duration_sec=0.1,
                runs=1,
                total_cores=4,
                size=4 * cs.KIB,
            )
            self.assertTrue(md.startswith("Command: `python benchmarks/core_scaling.py --ceiling-probe"))
            self.assertIn("PUT 4 KiB", md)
            self.assertIn("GET 4 KiB", md)
            self.assertIn("Client CPU", md)


SAMPLE_METRICS = """# HELP awanfs_disk_syncs_total fsync / FlushFileBuffers calls.
# TYPE awanfs_disk_syncs_total counter
awanfs_disk_syncs_total 120
# HELP awanfs_disk_write_bytes_total Bytes passed to disk write calls.
# TYPE awanfs_disk_write_bytes_total counter
awanfs_disk_write_bytes_total 268435456
awanfs_disk_writes_total 4000
awanfs_peak_inflight_bytes 67108864
awanfs_requests_total{method="PUT",status="200"} 999
"""


class PostMortemMatrixTests(unittest.TestCase):
    """#431: an AwanFS-only matrix with the server's sync counters per phase (#430)."""

    def test_servers_flag_limits_the_matrix_and_rejects_unknown_names(self):
        self.assertEqual(cs.parse_servers(""), list(cs.SERVERS))
        self.assertEqual(cs.parse_servers("AwanFS"), ["AwanFS"])
        self.assertEqual(cs.parse_servers("awanfs, seaweedfs"), ["AwanFS", "SeaweedFS"])
        with self.assertRaises(ValueError):
            cs.parse_servers("AwanFS,Ceph")

    def test_metrics_text_parses_into_the_work_counters(self):
        got = cs.parse_awanfs_metrics(SAMPLE_METRICS)
        self.assertEqual(got["awanfs_disk_syncs_total"], 120.0)
        self.assertEqual(got["awanfs_disk_write_bytes_total"], 268435456.0)
        self.assertEqual(got["awanfs_peak_inflight_bytes"], 67108864.0)
        self.assertNotIn("awanfs_requests_total", got)

    def test_metrics_text_parses_simd_md5_counters(self):
        sample = SAMPLE_METRICS + (
            "awanfs_md5_simd_max_lanes 8\n"
            "awanfs_md5_scalar_jobs_total 12\n"
            "awanfs_md5_simd_jobs_total 128\n"
            "awanfs_md5_simd_batches_total 16\n"
            "awanfs_md5_simd_batch_lanes_total 128\n"
            "awanfs_md5_simd_blocks_total 262144\n"
            "awanfs_md5_simd_batches_4_total 2\n"
            "awanfs_md5_simd_batches_8_total 14\n"
            "awanfs_md5_simd_batches_16_total 0\n"
        )
        got = cs.parse_awanfs_metrics(sample)
        self.assertEqual(got["awanfs_md5_simd_max_lanes"], 8.0)
        self.assertEqual(got["awanfs_md5_simd_jobs_total"], 128.0)
        self.assertEqual(got["awanfs_md5_simd_batches_8_total"], 14.0)
        self.assertEqual(got["awanfs_md5_simd_batches_16_total"], 0.0)

    def test_phase_work_derives_rates_from_before_and_after(self):
        before = {"awanfs_disk_syncs_total": 100.0, "awanfs_disk_write_bytes_total": 0.0, "awanfs_peak_inflight_bytes": 0.0}
        after = {"awanfs_disk_syncs_total": 150.0, "awanfs_disk_write_bytes_total": 100.0 * cs.MIB, "awanfs_peak_inflight_bytes": 8.0 * cs.MIB}
        w = cs.phase_work(before, after, elapsed_sec=5.0, ops_per_sec=20.0)
        self.assertAlmostEqual(w.syncs_per_sec, 10.0)
        self.assertAlmostEqual(w.puts_per_sync, 2.0)
        self.assertAlmostEqual(w.mib_per_sync, 2.0)
        self.assertAlmostEqual(w.disk_mib_per_sec, 20.0)
        self.assertAlmostEqual(w.peak_inflight_mib, 8.0)

    def test_phase_with_no_syncs_reports_no_syncs(self):
        same = {"awanfs_disk_syncs_total": 7.0, "awanfs_disk_write_bytes_total": 0.0, "awanfs_peak_inflight_bytes": 0.0}
        w = cs.phase_work(same, dict(same), elapsed_sec=5.0, ops_per_sec=1000.0)
        self.assertEqual(w.syncs_per_sec, 0.0)
        self.assertIsNone(w.puts_per_sync)
        self.assertIsNone(w.mib_per_sync)
        self.assertEqual(cs.format_work_cells(w)[1:3], ["no syncs", "no syncs"])

    def test_matrix_scrapes_awanfs_counters_around_every_phase(self):
        scrapes = [
            {"awanfs_disk_syncs_total": 0.0, "awanfs_disk_write_bytes_total": 0.0, "awanfs_peak_inflight_bytes": 0.0},
            {"awanfs_disk_syncs_total": 40.0, "awanfs_disk_write_bytes_total": 40.0 * cs.MIB, "awanfs_peak_inflight_bytes": cs.MIB},
            {"awanfs_disk_syncs_total": 40.0, "awanfs_disk_write_bytes_total": 40.0 * cs.MIB, "awanfs_peak_inflight_bytes": cs.MIB},
            {"awanfs_disk_syncs_total": 60.0, "awanfs_disk_write_bytes_total": 80.0 * cs.MIB, "awanfs_peak_inflight_bytes": 2 * cs.MIB},
        ]
        proc = mock.Mock(pid=1234)
        with mock.patch.object(cs, "_prefill_server", return_value=None), \
                mock.patch.object(cs, "_stop_proc"), \
                mock.patch.object(cs, "pin_process"), \
                mock.patch.object(cs, "scrape_awanfs_metrics", side_effect=scrapes) as scrape, \
                mock.patch.object(cs, "_run_pattern_phase_with_cpu",
                                  side_effect=lambda *a, **k: cs.PointResult(ops_per_sec=100.0, p50_ms=1.0, p99_ms=2.0)):
            res = cs.measure_server_matrix_for_cores(
                server_name="AwanFS",
                starter=lambda: (proc, 9000, tempfile.mkdtemp(), os.path.join(tempfile.gettempdir(), "nolog.log")),
                n_cores=2,
                cli_cores=[2, 3],
                shares_cores=False,
                patterns=["seq-write"],
                sizes=[cs.MIB],
                concurrencies=[16, 64],
                duration_sec=1.0,
                seed=42,
                prefill_bytes=cs.MIB,
                scrape_work=True,
            )
        self.assertEqual(scrape.call_count, 4, "one scrape before and one after each phase")
        self.assertAlmostEqual(res[("seq-write", cs.MIB, 16)].work.mib_per_sync, 1.0)
        self.assertAlmostEqual(res[("seq-write", cs.MIB, 64)].work.mib_per_sync, 2.0)

    def test_other_servers_are_not_scraped(self):
        proc = mock.Mock(pid=1234)
        with mock.patch.object(cs, "_prefill_server", return_value=None), \
                mock.patch.object(cs, "_stop_proc"), \
                mock.patch.object(cs, "pin_process"), \
                mock.patch.object(cs, "scrape_awanfs_metrics") as scrape, \
                mock.patch.object(cs, "_run_pattern_phase_with_cpu", return_value=cs.PointResult(ops_per_sec=100.0, p50_ms=1.0, p99_ms=2.0)):
            res = cs.measure_server_matrix_for_cores(
                server_name="MinIO",
                starter=lambda: (proc, 9000, tempfile.mkdtemp(), os.path.join(tempfile.gettempdir(), "nolog.log")),
                n_cores=2, cli_cores=[2, 3], shares_cores=False, patterns=["seq-write"], sizes=[cs.MIB],
                concurrencies=[16], duration_sec=1.0, seed=42, prefill_bytes=cs.MIB,
            )
        scrape.assert_not_called()
        self.assertIsNone(res[("seq-write", cs.MIB, 16)].work)

    def test_aggregate_runs_keeps_the_median_work(self):
        w = lambda s: cs.PhaseWork(syncs_per_sec=s, puts_per_sync=100.0 / s, mib_per_sync=1.0, disk_mib_per_sec=s, peak_inflight_mib=1.0)
        agg = cs.aggregate_runs([
            cs.PointResult(ops_per_sec=100.0, p50_ms=1.0, p99_ms=2.0, work=w(10.0)),
            cs.PointResult(ops_per_sec=100.0, p50_ms=1.0, p99_ms=2.0, work=w(20.0)),
            cs.PointResult(ops_per_sec=100.0, p50_ms=1.0, p99_ms=2.0, work=w(30.0)),
        ])
        self.assertAlmostEqual(agg.work.syncs_per_sec, 20.0)

    def test_fast_every_concurrency_runs_fast_at_every_listed_concurrency(self):
        self.assertEqual(cs.fast_concurrencies_for(8, [16, 64, 128, 256], every=True), [16, 64, 128, 256])
        self.assertEqual(cs.fast_concurrencies_for(8, [16, 64, 128, 256], every=False), [64, 128])

    def _work_report(self, servers):
        pt = lambda: cs.PointResult(ops_per_sec=300.0, mib_per_sec=300.0, p50_ms=1.0, p99_ms=2.0, cpu_pct=100.0,
                                    work=cs.PhaseWork(syncs_per_sec=30.0, puts_per_sync=10.0, mib_per_sync=10.0,
                                                      disk_mib_per_sec=300.0, peak_inflight_mib=64.0))
        results = {"seq-write": {cs.MIB: {srv: {8: {64: pt()}} for srv in servers}}}
        return cs.render_matrix_report(
            cmd="x", patterns=["seq-write"], sizes=[cs.MIB], cores=[8], concurrencies=[64], results=results,
            total_cores=16, runs=1, duration_sec=1.0, seed=42, memory_budget="", prefill_bytes=cs.MIB,
            chart_paths=[], fast_by_size={cs.MIB: {8: {64: pt()}}}, servers=servers,
        )

    def test_matrix_report_has_a_work_table_row_per_awanfs_phase_for_group_and_fast(self):
        md = self._work_report(["AwanFS"])
        self.assertIn("## AwanFS work per phase", md)
        self.assertIn("| Durability | Pattern | Size | Cores | Concurrency | ops/s | syncs/s | PUTs per sync | MiB per sync | disk MiB/s | peak in-flight MiB |", md)
        self.assertIn("| group | seq-write | 1 MiB | 8 | 64 | 300 | 30.0 | 10.0 | 10.00 | 300.0 | 64.0 |", md)
        self.assertIn("| fast | seq-write | 1 MiB | 8 | 64 | 300 | 30.0 | 10.0 | 10.00 | 300.0 | 64.0 |", md)

    def test_matrix_report_lists_only_the_servers_that_ran(self):
        md = self._work_report(["AwanFS"])
        self.assertIn("| AwanFS | seq-write |", md)
        self.assertNotIn("| MinIO | seq-write |", md)
        self.assertNotIn("| RustFS | seq-write |", md)


class TestWarpDriverSupport559(unittest.TestCase):
    def test_build_warp_command_put_get_and_mixed_70_30(self):
        put_cmd = cs.build_warp_command(
            warp_bin="/tmp/warp",
            op="put",
            host_port="127.0.0.1:9000",
            access_key="ak",
            secret_key="sk",
            bucket="bkt",
            concurrent=64,
            duration_sec=3.0,
            obj_size="4KiB",
            benchdata_path="/tmp/bdata",
        )
        self.assertEqual(put_cmd[:2], ["/tmp/warp", "put"])
        self.assertIn("--noclear", put_cmd)
        self.assertIn("--json", put_cmd)
        self.assertIn("4KiB", put_cmd)
        self.assertIn("64", put_cmd)

        mix_cmd = cs.build_warp_command(
            warp_bin="warp",
            op="mixed",
            host_port="127.0.0.1:9001",
            access_key="ak",
            secret_key="sk",
            bucket="bkt",
            concurrent=256,
            duration_sec=5.0,
            obj_size="64KiB",
            objects=100000,
            get_distrib=70,
            put_distrib=30,
        )
        self.assertEqual(mix_cmd[:2], ["warp", "mixed"])
        self.assertEqual(mix_cmd[mix_cmd.index("--objects") + 1], "100000")
        self.assertEqual(mix_cmd[mix_cmd.index("--get-distrib") + 1], "70")
        self.assertEqual(mix_cmd[mix_cmd.index("--put-distrib") + 1], "30")

    def test_parse_warp_json_realtime_aggregated_and_errors(self):
        rt = '{"v":2,"total":{"throughput_by_host":{"h1":{"bytes":41943040,"ops":10240,"measure_duration_millis":2000}},"total_errors":0,"requests_by_client":{"c1":[{"single_sized_requests":{"requests":10240,"dur_median_millis":1.2,"dur_99_millis":4.5}}]}}}'
        pt = cs.parse_warp_json(rt)
        self.assertTrue(pt.measured)
        self.assertAlmostEqual(pt.ops_per_sec, 5120.0)
        self.assertAlmostEqual(pt.mib_per_sec, 20.0)
        self.assertAlmostEqual(pt.p50_ms, 1.2)
        self.assertAlmostEqual(pt.p99_ms, 4.5)

        agg = '{"operations":[{"skipped":false,"throughput":{"bytes":104857600,"ops":100,"measure_duration_millis":1000},"single_sized_requests":{"requests":100,"dur_median_millis":8.0,"dur_99_millis":19.5}}]}'
        pt2 = cs.parse_warp_json(agg)
        self.assertTrue(pt2.measured)
        self.assertAlmostEqual(pt2.ops_per_sec, 100.0)
        self.assertAlmostEqual(pt2.mib_per_sec, 100.0)

        bad = cs.parse_warp_json("not json")
        self.assertFalse(bad.measured)
        self.assertIn("invalid warp JSON", bad.reason)

    def test_format_median_spread(self):
        self.assertEqual(cs.format_median_spread([100.0, 120.0, 110.0]), "110.0 (100.0..120.0)")
        self.assertEqual(cs.format_median_spread([110.0]), "110.0")
        self.assertEqual(cs.format_median_spread([]), "-")

    def test_parse_patterns_accepts_mixed_and_resolve_driver(self):
        self.assertEqual(cs.parse_patterns("seq-write,mixed"), ["seq-write", "mixed"])
        self.assertEqual(cs.resolve_driver("auto", warp_bin="/tmp/warp"), "warp")
        self.assertEqual(cs.resolve_driver("auto", warp_bin=None), "python")
        self.assertEqual(cs.resolve_driver("python", warp_bin="/tmp/warp"), "python")
        with self.assertRaises(RuntimeError):
            cs.resolve_driver("warp", warp_bin=None)

    def test_run_warp_phase_with_cpu_and_matrix_dispatch(self):
        sample_json = '{"v":2,"total":{"throughput_by_host":{"h1":{"bytes":8388608,"ops":2048,"measure_duration_millis":1000}},"total_errors":0,"requests_by_client":{"c1":[{"single_sized_requests":{"requests":2048,"dur_median_millis":0.8,"dur_99_millis":2.4}}]}}}'

        class FakeProc:
            def __init__(self, out_fh):
                self.pid = 5555
                self._out = out_fh

            def wait(self, timeout=None):
                self._out.write(sample_json.encode("utf-8"))
                self._out.flush()
                return 0

        popen_cmds = []

        def fake_spawn(cmd, cores, log_path=None, env=None, stdout=None, stderr=None):
            popen_cmds.append(cmd)
            return FakeProc(stdout)

        cpu_vals = iter([(1.0, 0.5), (1.4, 0.6)])
        with mock.patch.object(cs, "_spawn_pinned_stdio", side_effect=fake_spawn), \
                mock.patch.object(cs, "process_cpu_times_total", side_effect=lambda _pid: next(cpu_vals)):
            pt = cs._run_warp_phase_with_cpu(
                warp_bin="/tmp/warp",
                host="127.0.0.1",
                port=9000,
                bucket="bkt",
                op="mixed",
                size=4 * cs.KIB,
                concurrency=64,
                duration_sec=1.0,
                server_pid=1234,
                n_cores=2,
                shares_cores=False,
                cli_cores=[2, 3],
                access_key="ak",
                secret_key="sk",
                objects=50000,
            )
        self.assertTrue(pt.measured)
        self.assertEqual(len(popen_cmds), 1)
        self.assertEqual(popen_cmds[0][:2], ["/tmp/warp", "mixed"])
        self.assertEqual(popen_cmds[0][popen_cmds[0].index("--objects") + 1], "50000")
        self.assertAlmostEqual(pt.ops_per_sec, 2048.0)
        self.assertIsNotNone(pt.cpu_pct)

    def test_start_awanfs_passes_credentials_for_warp_and_anonymous_for_python(self):
        spawn_calls = []

        class P:
            pid = 99

            def poll(self):
                return None

        def fake_spawn(argv, n_cores, log_path, env=None):
            spawn_calls.append((list(argv), dict(env or {})))
            return P()

        fake_conn = mock.Mock()
        fake_conn.getresponse.return_value = mock.Mock(status=200, read=lambda: b"")
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(cs, "_spawn_pinned", side_effect=fake_spawn), \
                mock.patch.object(cs, "_wait_port", return_value=None), \
                mock.patch.object(cs.http.client, "HTTPConnection", return_value=fake_conn):
            fake_bin = os.path.join(d, "awanfs")
            with open(fake_bin, "wb") as fh:
                fh.write(b"")
            auth = cs.S3Auth("minioadmin", "minioadmin")
            cs._start_awanfs(fake_bin, 2, d, auth=auth)
            cs._start_awanfs(fake_bin, 2, d, auth=None)

        self.assertNotIn("--allow-anonymous", spawn_calls[0][0])
        self.assertEqual(spawn_calls[0][1].get("AWANFS_ACCESS_KEY"), "minioadmin")
        self.assertIn("--allow-anonymous", spawn_calls[1][0])


if __name__ == "__main__":
    unittest.main()
