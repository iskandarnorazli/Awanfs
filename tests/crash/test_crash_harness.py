"""Unit and end-to-end self-tests for tests/crash/crash_harness.py (#768)."""

import hashlib
import http.server
import json
import os
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse
import xml.etree.ElementTree as ET

sys.path.insert(0, str(Path(__file__).resolve().parent))
import crash_harness  # noqa: E402


class MockS3Store:
    """File-backed S3 mock with optional fault injection for self-tests."""

    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.lock = threading.Lock()
        self.buckets_dir = data_dir / "buckets"
        self.buckets_dir.mkdir(parents=True, exist_ok=True)
        self.orphan_keys: Dict[str, List[Tuple[str, int]]] = {}

    def create_bucket(self, bucket: str) -> None:
        with self.lock:
            (self.buckets_dir / bucket).mkdir(parents=True, exist_ok=True)

    def put_object(self, bucket: str, key: str, body: bytes) -> str:
        with self.lock:
            bdir = self.buckets_dir / bucket
            bdir.mkdir(parents=True, exist_ok=True)
            obj_path = bdir / key.replace("/", "__")
            obj_path.write_bytes(body)
            return hashlib.md5(body).hexdigest()

    def get_object(self, bucket: str, key: str) -> Optional[bytes]:
        with self.lock:
            obj_path = self.buckets_dir / bucket / key.replace("/", "__")
            if not obj_path.exists():
                return None
            return obj_path.read_bytes()

    def delete_object(self, bucket: str, key: str) -> None:
        with self.lock:
            obj_path = self.buckets_dir / bucket / key.replace("/", "__")
            if obj_path.exists():
                obj_path.unlink()

    def list_objects(self, bucket: str) -> List[Tuple[str, int]]:
        with self.lock:
            bdir = self.buckets_dir / bucket
            if not bdir.exists():
                return []
            items: List[Tuple[str, int]] = []
            for p in sorted(bdir.iterdir()):
                if p.is_file() and not p.name.startswith("."):
                    key = p.name.replace("__", "/")
                    items.append((key, p.stat().st_size))
            for orphan_key, orphan_size in self.orphan_keys.get(bucket, []):
                items.append((orphan_key, orphan_size))
            return items


class _ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class InProcessMockServerController:
    """Adapter implementing the ServerController protocol over a mock HTTP server."""

    def __init__(self, data_dir: Path, on_before_restart=None):
        self.data_dir = data_dir
        self.on_before_restart = on_before_restart
        self.store = MockS3Store(data_dir)
        self.httpd: Optional[_ThreadingHTTPServer] = None
        self.thread: Optional[threading.Thread] = None
        self.port: int = 0
        self.restart_count = 0

    def start(self) -> str:
        store = self.store

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                pass

            def _send(self, code: int, body: bytes = b"", content_type: str = "application/octet-stream", headers=None):
                self.send_response(code)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                if headers:
                    for k, v in headers.items():
                        self.send_header(k, v)
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def do_GET(self):
                parsed = urlparse(self.path)
                if parsed.path in ("/_awanfs/health/ready", "/_awanfs/health/live"):
                    self._send(200, b"ok", "text/plain")
                    return
                parts = parsed.path.lstrip("/").split("/", 1)
                bucket = parts[0]
                if len(parts) == 1 or parts[1] == "":
                    qs = parse_qs(parsed.query)
                    if qs.get("list-type") == ["2"]:
                        items = store.list_objects(bucket)
                        max_keys = int(qs.get("max-keys", ["1000"])[0])
                        token = qs.get("continuation-token", [None])[0]
                        start = int(token) if token is not None else 0
                        page = items[start : start + max_keys]
                        truncated = (start + max_keys) < len(items)
                        root = ET.Element("ListBucketResult", xmlns="http://s3.amazonaws.com/doc/2006-03-01/")
                        ET.SubElement(root, "Name").text = bucket
                        ET.SubElement(root, "IsTruncated").text = "true" if truncated else "false"
                        if truncated:
                            ET.SubElement(root, "NextContinuationToken").text = str(start + max_keys)
                        for k, sz in page:
                            c = ET.SubElement(root, "Contents")
                            ET.SubElement(c, "Key").text = k
                            ET.SubElement(c, "Size").text = str(sz)
                        xml_bytes = ET.tostring(root, encoding="utf-8", xml_declaration=True)
                        self._send(200, xml_bytes, "application/xml")
                        return
                    self._send(200, b"", "application/xml")
                    return
                key = parts[1]
                data = store.get_object(bucket, key)
                if data is None:
                    self._send(404, b"<Error><Code>NoSuchKey</Code></Error>", "application/xml")
                else:
                    self._send(200, data)

            def do_PUT(self):
                parsed = urlparse(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                parts = parsed.path.lstrip("/").split("/", 1)
                bucket = parts[0]
                if len(parts) == 1 or parts[1] == "":
                    store.create_bucket(bucket)
                    self._send(200, b"")
                    return
                key = parts[1]
                etag = store.put_object(bucket, key, body)
                self._send(200, b"", headers={"ETag": f'"{etag}"'})

            def do_DELETE(self):
                parsed = urlparse(self.path)
                parts = parsed.path.lstrip("/").split("/", 1)
                if len(parts) == 2 and parts[1]:
                    store.delete_object(parts[0], parts[1])
                self._send(204, b"")

        self.httpd = _ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        return f"http://127.0.0.1:{self.port}"

    def kill(self) -> None:
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.httpd = None
        if self.thread is not None:
            self.thread.join(timeout=5)
            self.thread = None

    def restart(self) -> str:
        self.restart_count += 1
        if self.on_before_restart is not None:
            self.on_before_restart(self.store, self.restart_count)
        return self.start()


class CrashHarnessUnitTests(unittest.TestCase):
    def test_deterministic_payload(self):
        p1, h1 = crash_harness.generate_payload(seed=42, key="k1", gen=3, size=65536)
        p2, h2 = crash_harness.generate_payload(seed=42, key="k1", gen=3, size=65536)
        p3, h3 = crash_harness.generate_payload(seed=42, key="k1", gen=4, size=65536)
        self.assertEqual(len(p1), 65536)
        self.assertEqual(p1, p2)
        self.assertEqual(h1, h2)
        self.assertEqual(h1, hashlib.sha256(p1).hexdigest())
        self.assertNotEqual(h1, h3)

        empty, empty_hash = crash_harness.generate_payload(seed=1, key="z", gen=1, size=0)
        self.assertEqual(empty, b"")
        self.assertEqual(empty_hash, hashlib.sha256(b"").hexdigest())

    def test_parse_list_objects_v2_xml(self):
        xml_ns = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            b"<Name>crash-bkt</Name>"
            b"<IsTruncated>true</IsTruncated>"
            b"<NextContinuationToken>tok-123</NextContinuationToken>"
            b"<Contents><Key>w0/obj-1</Key><Size>17</Size></Contents>"
            b"<Contents><Key>w1/obj-2</Key><Size>65536</Size></Contents>"
            b"</ListBucketResult>"
        )
        items, truncated, token = crash_harness.parse_list_objects_v2(xml_ns)
        self.assertEqual(items, [("w0/obj-1", 17), ("w1/obj-2", 65536)])
        self.assertTrue(truncated)
        self.assertEqual(token, "tok-123")

    def test_dm_table_builders(self):
        normal = crash_harness.build_dm_flakey_normal_table(sectors=262144, backing_dev="/dev/loop7")
        drop = crash_harness.build_dm_flakey_drop_writes_table(sectors=262144, backing_dev="/dev/loop7")
        dust = crash_harness.build_dm_dust_table(sectors=262144, backing_dev="/dev/loop7", block_size=4096)
        self.assertEqual(normal, "0 262144 flakey /dev/loop7 0 180 0")
        self.assertEqual(drop, "0 262144 flakey /dev/loop7 0 0 180 1 drop_writes")
        self.assertEqual(dust, "0 262144 dust /dev/loop7 0 4096")

    def test_select_fault_mode_auto(self):
        caps_dm = crash_harness.Capabilities(
            is_linux=True,
            has_sudo=True,
            has_losetup=True,
            has_dmsetup=True,
            has_dm_flakey=True,
            has_dm_dust=False,
            available_mkfs=["ext4"],
        )
        self.assertEqual(crash_harness.select_fault_mode("auto", caps_dm), "dm-flakey")

        caps_no_dm = crash_harness.Capabilities(
            is_linux=True,
            has_sudo=True,
            has_losetup=True,
            has_dmsetup=False,
            has_dm_flakey=False,
            has_dm_dust=False,
            available_mkfs=["ext4"],
        )
        self.assertEqual(crash_harness.select_fault_mode("auto", caps_no_dm), "sigkill")

    def test_oracle_convergence_and_fault_detection(self):
        oracle = crash_harness.KeyOracle()
        v1 = crash_harness.ObjectState(sha256="aaa", size=10)
        v2 = crash_harness.ObjectState(sha256="bbb", size=20)
        v_bad = crash_harness.ObjectState(sha256="corrupt", size=20)

        # Acked PUT k1
        oracle.begin_op("k1", v1)
        oracle.ack_op("k1", v1)

        # Acked DELETE k2
        oracle.begin_op("k2", v1)
        oracle.ack_op("k2", v1)
        oracle.begin_op("k2", None)
        oracle.ack_op("k2", None)

        # In-flight PUT k3 (was v1, upgrading to v2)
        oracle.begin_op("k3", v1)
        oracle.ack_op("k3", v1)
        oracle.begin_op("k3", v2)

        # Case 1: clean convergence where in-flight k3 persisted as v2
        violations = oracle.reconcile(
            observed_get={"k1": v1, "k3": v2},
            observed_list={"k1": 10, "k3": 20},
        )
        self.assertEqual(violations, [])
        self.assertEqual(oracle.committed["k3"], v2)
        self.assertEqual(oracle.in_flight, {})

        # Case 2: lost acknowledged write on k1 + resurrected delete on k2 + corrupt k3
        violations = oracle.reconcile(
            observed_get={"k2": v1, "k3": v_bad},
            observed_list={"k2": 10, "k3": 20, "orphan-key": 99},
        )
        kinds = {v.kind for v in violations}
        self.assertIn("lost_acknowledged_write", kinds)
        self.assertIn("resurrected_delete", kinds)
        self.assertIn("silent_data_corruption", kinds)
        self.assertIn("orphan_index_entry", kinds)

    def test_oracle_preserves_multiple_uncertain_in_flight_states(self):
        v_prev = crash_harness.ObjectState(sha256="prev", size=10)
        v_a = crash_harness.ObjectState(sha256="aaa", size=20)
        v_b = crash_harness.ObjectState(sha256="bbb", size=30)
        v_bad = crash_harness.ObjectState(sha256="corrupt", size=20)

        for observed in (v_prev, v_a, v_b):
            oracle = crash_harness.KeyOracle()
            oracle.begin_op("k", v_prev)
            oracle.ack_op("k", v_prev)
            oracle.begin_op("k", v_a)
            oracle.fail_op("k")
            oracle.begin_op("k", v_b)
            oracle.fail_op("k")

            violations = oracle.reconcile(
                observed_get={"k": observed},
                observed_list={"k": observed.size},
            )
            self.assertEqual(violations, [], msg=f"expected {observed} to be accepted")
            self.assertEqual(oracle.committed["k"], observed)

        # Any unattempted/corrupted state must still be rejected.
        oracle = crash_harness.KeyOracle()
        oracle.begin_op("k", v_prev)
        oracle.ack_op("k", v_prev)
        oracle.begin_op("k", v_a)
        oracle.fail_op("k")
        oracle.begin_op("k", v_b)
        oracle.fail_op("k")

        violations = oracle.reconcile(
            observed_get={"k": v_bad},
            observed_list={"k": v_bad.size},
        )
        self.assertEqual([v.kind for v in violations], ["silent_data_corruption"])

    def test_oracle_classifies_missing_committed_key_with_inflight_put_as_lost_write(self):
        v_prev = crash_harness.ObjectState(sha256="prev", size=10)
        v_new = crash_harness.ObjectState(sha256="new", size=20)
        v_bad = crash_harness.ObjectState(sha256="corrupt", size=20)

        # Committed v_prev with an in-flight PUT (no pending DELETE): missing on disk
        # must be classified as lost_acknowledged_write, not silent_data_corruption (#930).
        oracle = crash_harness.KeyOracle()
        oracle.begin_op("k", v_prev)
        oracle.ack_op("k", v_prev)
        oracle.begin_op("k", v_new)

        violations = oracle.reconcile(observed_get={}, observed_list={})
        self.assertEqual([v.kind for v in violations], ["lost_acknowledged_write"])

        # Same state but with unexpected/corrupt bytes still reports silent_data_corruption.
        oracle2 = crash_harness.KeyOracle()
        oracle2.begin_op("k", v_prev)
        oracle2.ack_op("k", v_prev)
        oracle2.begin_op("k", v_new)

        violations2 = oracle2.reconcile(
            observed_get={"k": v_bad},
            observed_list={"k": v_bad.size},
        )
        self.assertEqual([v.kind for v in violations2], ["silent_data_corruption"])

    def test_dm_flakey_power_cut_kills_process_before_drop_writes(self):
        events: List[str] = []

        class FakeProc:
            pid = 999999

            def poll(self):
                return None

            def kill(self):
                events.append("kill_proc")

            def wait(self, timeout=None):
                events.append("wait_proc")
                return -9

        class FakeLoopDevice:
            def begin_power_cut(self):
                events.append("begin_power_cut")

            def remount_after_crash(self):
                events.append("remount_after_crash")

        with tempfile.TemporaryDirectory() as tmp:
            ctrl = crash_harness.AwanfsServerController(
                binary=Path(tmp) / "awanfs",
                data_dir=Path(tmp) / "data",
                log_dir=Path(tmp) / "logs",
                loop_device=FakeLoopDevice(),
            )
            ctrl.proc = FakeProc()
            # On POSIX, patch os.kill so we don't signal a real PID.
            orig_os_kill = os.kill if hasattr(os, "kill") else None
            try:
                if hasattr(os, "kill") and hasattr(crash_harness.signal, "SIGKILL"):
                    os.kill = lambda _pid, _sig: events.append("kill_proc")
                ctrl.kill()
            finally:
                if orig_os_kill is not None:
                    os.kill = orig_os_kill

        self.assertEqual(events, ["kill_proc", "wait_proc", "begin_power_cut"])

    def test_e2e_crash_loop_passes_on_clean_store(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctrl = InProcessMockServerController(Path(tmp))
            try:
                report = crash_harness.run_crash_loop(
                    controller=ctrl,
                    bucket="crash-test-bkt",
                    cycles=2,
                    workers=3,
                    cycle_seconds=0.35,
                    seed=768,
                    size_choices=[0, 17, 65536, 1048576],
                )
                self.assertTrue(report["passed"], msg=json.dumps(report, indent=2))
                self.assertEqual(report["total_violations"], 0)
                self.assertGreater(report["total_acked_puts"], 0)
                self.assertEqual(len(report["cycles"]), 2)
            finally:
                ctrl.kill()

    def test_e2e_negative_control_detects_dropped_acked_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            def drop_one_acked_file(store: MockS3Store, _restart_num: int):
                bdir = store.buckets_dir / "crash-neg-bkt"
                if bdir.exists():
                    files = sorted(p for p in bdir.iterdir() if p.is_file())
                    if files:
                        files[0].unlink()

            ctrl = InProcessMockServerController(Path(tmp), on_before_restart=drop_one_acked_file)
            try:
                report = crash_harness.run_crash_loop(
                    controller=ctrl,
                    bucket="crash-neg-bkt",
                    cycles=1,
                    workers=2,
                    cycle_seconds=0.35,
                    seed=768,
                    size_choices=[64, 4096],
                )
                self.assertFalse(report["passed"])
                self.assertGreater(report["total_violations"], 0)
                kinds = {v["kind"] for c in report["cycles"] for v in c["violations"]}
                self.assertIn("lost_acknowledged_write", kinds)
            finally:
                ctrl.kill()

    def test_e2e_negative_control_detects_silent_corruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            def corrupt_one_file(store: MockS3Store, _restart_num: int):
                bdir = store.buckets_dir / "crash-corrupt-bkt"
                if bdir.exists():
                    files = sorted(p for p in bdir.iterdir() if p.is_file() and p.stat().st_size > 0)
                    if files:
                        data = bytearray(files[0].read_bytes())
                        data[0] ^= 0xFF
                        files[0].write_bytes(bytes(data))

            ctrl = InProcessMockServerController(Path(tmp), on_before_restart=corrupt_one_file)
            try:
                report = crash_harness.run_crash_loop(
                    controller=ctrl,
                    bucket="crash-corrupt-bkt",
                    cycles=1,
                    workers=2,
                    cycle_seconds=0.35,
                    seed=769,
                    size_choices=[64, 4096],
                )
                self.assertFalse(report["passed"])
                kinds = {v["kind"] for c in report["cycles"] for v in c["violations"]}
                self.assertIn("silent_data_corruption", kinds)
            finally:
                ctrl.kill()

    def test_e2e_negative_control_detects_orphan_index_entry(self):
        with tempfile.TemporaryDirectory() as tmp:
            def inject_orphan(store: MockS3Store, _restart_num: int):
                store.orphan_keys["crash-orphan-bkt"] = [("w0/ghost-key", 128)]

            ctrl = InProcessMockServerController(Path(tmp), on_before_restart=inject_orphan)
            try:
                report = crash_harness.run_crash_loop(
                    controller=ctrl,
                    bucket="crash-orphan-bkt",
                    cycles=1,
                    workers=2,
                    cycle_seconds=0.3,
                    seed=770,
                    size_choices=[64],
                )
                self.assertFalse(report["passed"])
                kinds = {v["kind"] for c in report["cycles"] for v in c["violations"]}
                self.assertIn("orphan_index_entry", kinds)
            finally:
                ctrl.kill()

    def test_e2e_unrecoverable_restart_recorded_as_violation(self):
        with tempfile.TemporaryDirectory() as tmp:
            def fail_restart(_store: MockS3Store, _restart_num: int):
                raise RuntimeError("awanfs exited early with code 2: volume 3: InvalidSuperblock")

            ctrl = InProcessMockServerController(Path(tmp), on_before_restart=fail_restart)
            try:
                report = crash_harness.run_crash_loop(
                    controller=ctrl,
                    bucket="crash-unrec-bkt",
                    cycles=2,
                    workers=2,
                    cycle_seconds=0.3,
                    seed=771,
                    size_choices=[64],
                )
                self.assertFalse(report["passed"])
                self.assertEqual(report["total_violations"], 1)
                self.assertEqual(len(report["cycles"]), 1)
                v = report["cycles"][0]["violations"][0]
                self.assertEqual(v["kind"], "unrecoverable_after_crash")
                self.assertEqual(v["key"], "<server>")
                self.assertIn("InvalidSuperblock", v["detail"])
            finally:
                ctrl.kill()


if __name__ == "__main__":
    unittest.main()
