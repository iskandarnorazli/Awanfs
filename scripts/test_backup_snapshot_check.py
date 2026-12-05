"""Tests for the verdict of scripts/backup_snapshot_check.py (#674): which restored states are
consistent with a backup taken at one moment.

    python3 scripts/test_backup_snapshot_check.py
"""

import os
import sys
import unittest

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


if __name__ == "__main__":
    unittest.main()
