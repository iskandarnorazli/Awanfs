"""Tests for scripts/check_action_pins.py (#627).

    python3 scripts/test_check_action_pins.py
"""

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import check_action_pins as c  # noqa: E402

SHA = "11d5960a326750d5838078e36cf38b85af677262"


class Lines(unittest.TestCase):
    def problems(self, line):
        return c.check_text("wf.yml", line + "\n")[0]

    def test_a_pinned_line_with_its_tag_passes(self):
        self.assertEqual(self.problems(f"      - uses: actions/checkout@{SHA} # v4.4.0"), [])

    def test_a_tag_fails(self):
        p = self.problems("      - uses: actions/checkout@v4")
        self.assertEqual(len(p), 1)
        self.assertIn("actions/checkout@v4", p[0])

    def test_a_39_character_sha_fails(self):
        self.assertTrue(self.problems(f"      - uses: actions/checkout@{SHA[:39]} # v4"))

    def test_a_pin_without_its_tag_comment_fails(self):
        p = self.problems(f"        uses: actions/checkout@{SHA}")
        self.assertTrue(p)
        self.assertIn("# <tag>", p[0])

    def test_a_local_action_passes(self):
        self.assertEqual(self.problems("      - uses: ./.github/actions/setup"), [])

    def test_a_docker_image_by_digest_passes_and_by_tag_fails(self):
        self.assertEqual(self.problems("      - uses: docker://alpine@sha256:" + "a" * 64), [])
        self.assertTrue(self.problems("      - uses: docker://alpine:3.20"))

    def test_quoted_values_are_read(self):
        self.assertEqual(self.problems(f"      - uses: 'actions/checkout@{SHA}' # v4.4.0"), [])
        self.assertTrue(self.problems('      - uses: "actions/checkout@v4"'))

    def test_uses_lines_are_counted(self):
        text = f"      - uses: actions/checkout@{SHA} # v4\n      - run: echo uses: x\n        uses: a/b@{SHA} # v1\n"
        self.assertEqual(c.check_text("wf.yml", text)[1], 2)


class Directory(unittest.TestCase):
    def test_a_directory_is_checked_file_by_file(self):
        d = Path(tempfile.mkdtemp())
        (d / "ok.yml").write_text(f"jobs:\n  a:\n    steps:\n      - uses: actions/checkout@{SHA} # v4\n")
        (d / "bad.yaml").write_text("jobs:\n  a:\n    steps:\n      - uses: actions/cache@v4\n")
        problems, count = c.check_dir(d)
        self.assertEqual(count, 2)
        self.assertEqual(len(problems), 1)
        self.assertIn("bad.yaml:4", problems[0])


if __name__ == "__main__":
    unittest.main()
