"""Tests for the verdict of scripts/backup_snapshot_check.py (#674): which restored states are
consistent with a backup taken at one moment.

    python3 scripts/test_backup_snapshot_check.py
"""

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import backup_snapshot_check as b  # noqa: E402


def w(key, sha, sent, acked):
    return b.Write(key=key, sha=sha, sent=sent, acked=acked)


class Verdict(unittest.TestCase):
    # The backup started at t=10.
    T = 10.0

    def test_an_object_acknowledged_before_the_backup_must_be_there(self):
        writes = [w("a", "s1", 1, 2)]
        self.assertEqual(b.verdict(writes, self.T, {"a": "s1"}), [])
        self.assertIn("a: acknowledged before the backup, missing", b.verdict(writes, self.T, {}))

    def test_its_bytes_must_be_the_acknowledged_ones(self):
        writes = [w("a", "s1", 1, 2)]
        self.assertIn("a: restored bytes sha256 zz are none of the writes allowed", b.verdict(writes, self.T, {"a": "zz"})[0])

    def test_a_later_overwrite_may_have_been_captured(self):
        writes = [w("a", "s1", 1, 2), w("a", "s2", 9, 12)]
        self.assertEqual(b.verdict(writes, self.T, {"a": "s1"}), [])
        self.assertEqual(b.verdict(writes, self.T, {"a": "s2"}), [])

    def test_an_overwrite_acknowledged_before_the_backup_replaces_the_old_bytes(self):
        writes = [w("a", "s1", 1, 2), w("a", "s2", 3, 4)]
        self.assertEqual(b.verdict(writes, self.T, {"a": "s2"}), [])
        self.assertTrue(b.verdict(writes, self.T, {"a": "s1"}))

    def test_an_unacknowledged_object_may_be_absent_or_whole(self):
        writes = [w("b", "s3", 9, None), w("c", "s4", 11, 12)]
        self.assertEqual(b.verdict(writes, self.T, {}), [])
        self.assertEqual(b.verdict(writes, self.T, {"b": "s3", "c": "s4"}), [])

    def test_a_half_present_object_is_a_failure(self):
        writes = [w("b", "s3", 9, None)]
        self.assertIn("b: restored bytes sha256 half", b.verdict(writes, self.T, {"b": "half"})[0])

    def test_an_object_nobody_wrote_is_a_failure(self):
        self.assertIn("ghost: restored, never written", b.verdict([], self.T, {"ghost": "x"}))

    def test_a_delete_acknowledged_before_the_backup_must_be_absent(self):
        writes = [w("a", "s1", 1, 2), w("a", None, 3, 4)]
        self.assertEqual(b.verdict(writes, self.T, {}), [])
        self.assertTrue(b.verdict(writes, self.T, {"a": "s1"}))

    def test_a_delete_in_flight_may_or_may_not_have_happened(self):
        writes = [w("a", "s1", 1, 2), w("a", None, 9, 12)]
        self.assertEqual(b.verdict(writes, self.T, {}), [])
        self.assertEqual(b.verdict(writes, self.T, {"a": "s1"}), [])

    def test_a_deleted_key_is_not_required(self):
        self.assertEqual(b.must_be_present([w("a", "s1", 1, 2), w("a", None, 3, 4)], self.T), set())

    def test_the_count_of_checked_objects(self):
        writes = [w("a", "s1", 1, 2), w("b", "s3", 9, None)]
        self.assertEqual(b.must_be_present(writes, self.T), {"a"})


class CorruptRestore(unittest.TestCase):
    def test_deletes_largest_volume_dat_and_keeps_others(self):
        with tempfile.TemporaryDirectory() as tmp:
            small = os.path.join(tmp, "volume_0001.dat")
            large = os.path.join(tmp, "volume_0002.dat")
            idx = os.path.join(tmp, "volume_0002.idx")
            manifest = os.path.join(tmp, "buckets.manifest")
            with open(small, "wb") as f:
                f.write(b"a" * 100)
            with open(large, "wb") as f:
                f.write(b"b" * 500)
            with open(idx, "wb") as f:
                f.write(b"c" * 42)
            with open(manifest, "wb") as f:
                f.write(b"+1:backup-check\n")

            removed_name, removed_size = b.corrupt_restore(tmp)
            self.assertEqual(removed_name, "volume_0002.dat")
            self.assertEqual(removed_size, 500)
            self.assertFalse(os.path.exists(large))
            self.assertTrue(os.path.exists(small))
            self.assertTrue(os.path.exists(idx))
            self.assertTrue(os.path.exists(manifest))

    def test_raises_when_no_volume_dat_exists(self):
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "volume_0001.idx"), "wb") as f:
                f.write(b"c" * 42)
            with self.assertRaises(b.smoke.SmokeError):
                b.corrupt_restore(tmp)


class NegativeControlRun(unittest.TestCase):
    def test_cli_help_lists_corrupt_restore(self):
        script = os.path.join(os.path.dirname(os.path.abspath(b.__file__)), "backup_snapshot_check.py")
        out = subprocess.run([sys.executable, script, "--help"], capture_output=True, text=True, check=True)
        self.assertIn("--corrupt-restore", out.stdout)

    def test_corrupt_restore_flag_causes_missing_acknowledged_key_failure(self):
        servers = {}
        next_port = [19000]

        def fake_free_port():
            next_port[0] += 1
            return next_port[0]

        class FakeServer:
            def __init__(self, binary, data_dir, port, log, extra_args=()):
                self.data_dir = data_dir
                self.port = port
                self.objects = {}
                self._lock = threading.Lock()

            def _save_locked(self):
                state_path = os.path.join(self.data_dir, "fake_objects.json")
                tmp_path = state_path + ".tmp"
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump({k: v.hex() for k, v in self.objects.items()}, f)
                os.replace(tmp_path, state_path)

            def start(self):
                os.makedirs(self.data_dir, exist_ok=True)
                state_path = os.path.join(self.data_dir, "fake_objects.json")
                vol_path = os.path.join(self.data_dir, "volume_0001.dat")
                if os.path.isfile(vol_path) and os.path.isfile(state_path):
                    with open(state_path, encoding="utf-8") as f:
                        self.objects = {k: bytes.fromhex(v) for k, v in json.load(f).items()}
                else:
                    self.objects = {}
                servers[self.port] = self

            def stop(self):
                os.makedirs(self.data_dir, exist_ok=True)
                with self._lock:
                    self._save_locked()
                servers.pop(self.port, None)

        def fake_s3(method, port, path, body=b""):
            srv = servers[port]
            if path == f"/{b.BUCKET}" and method == "PUT":
                return 200, b""
            prefix = f"/{b.BUCKET}/"
            key = path[len(prefix):] if path.startswith(prefix) else path
            if method == "PUT":
                with srv._lock:
                    srv.objects[key] = body
                    vol_path = os.path.join(srv.data_dir, "volume_0001.dat")
                    with open(vol_path, "ab") as f:
                        f.write(body)
                    srv._save_locked()
                return 200, b""
            if method == "GET":
                with srv._lock:
                    if key in srv.objects:
                        return 200, srv.objects[key]
                return 404, b""
            if method == "DELETE":
                with srv._lock:
                    srv.objects.pop(key, None)
                    srv._save_locked()
                return 204, b""
            raise AssertionError(f"unexpected {method} {path}")

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            snap_dir = os.path.join(tmp, "snap")
            restore_dir = os.path.join(tmp, "restored")
            copy_code = (
                "import os, shutil, sys; "
                "src, dst = sys.argv[1], sys.argv[2]; "
                "shutil.rmtree(dst, ignore_errors=True); "
                "shutil.copytree(src, dst, ignore=shutil.ignore_patterns('*.tmp'))"
            )
            backup_cmd = f'"{sys.executable}" -c "{copy_code}" "{data_dir}" "{snap_dir}"'
            restore_cmd = f'"{sys.executable}" -c "{copy_code}" "{snap_dir}" "{{restore}}"'
            base_argv = [
                "--binary", "fake-awanfs",
                "--data-dir", data_dir,
                "--backup-cmd", backup_cmd,
                "--restore-cmd", restore_cmd,
                "--restore-dir", restore_dir,
                "--seconds", "0.2",
                "--writers", "1",
            ]
            with mock.patch.object(b.smoke, "Server", FakeServer), \
                 mock.patch.object(b.smoke, "s3", side_effect=fake_s3), \
                 mock.patch.object(b.smoke, "free_port", side_effect=fake_free_port):
                buf_ok = io.StringIO()
                with contextlib.redirect_stdout(buf_ok):
                    rc_ok = b.main(base_argv)
                self.assertEqual(rc_ok, 0, buf_ok.getvalue())

                shutil.rmtree(snap_dir, ignore_errors=True)
                shutil.rmtree(data_dir, ignore_errors=True)

                buf_neg = io.StringIO()
                with contextlib.redirect_stdout(buf_neg):
                    rc_neg = b.main(base_argv + ["--corrupt-restore"])
                out = buf_neg.getvalue()
                self.assertEqual(rc_neg, 1, out)
                self.assertIn("negative control: removed volume_0001.dat", out)
                self.assertIn("acknowledged before the backup, missing", out)
                self.assertIn("backup check FAILED:", out)


if __name__ == "__main__":
    unittest.main()
