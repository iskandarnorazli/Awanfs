"""Tests for check_doc_links.py (#624): it finds what it claims to find.

    python3 scripts/test_check_doc_links.py
"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_doc_links as cdl  # noqa: E402


class CheckDocLinks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        os.makedirs(os.path.join(self.root, "server", "src"))
        open(os.path.join(self.root, "server", "src", "main.rs"), "w").close()
        open(os.path.join(self.root, "GOOD.md"), "w").close()

    def tearDown(self):
        self.tmp.cleanup()

    def check(self, text):
        md = os.path.join(self.root, "doc.md")
        with open(md, "w", encoding="utf-8") as fh:
            fh.write(text)
        return cdl.problems(md, root=self.root)

    def test_a_link_to_a_file_that_exists_passes(self):
        self.assertEqual(self.check("see [good](GOOD.md) and [anchor](GOOD.md#part)\n"), [])

    def test_a_link_to_a_missing_file_is_found(self):
        self.assertEqual(self.check("line one\nsee [gone](MISSING.md)\n"), [(2, "MISSING.md")])

    def test_a_missing_repository_path_in_a_code_span_is_found(self):
        self.assertEqual(self.check("`server/src/main.rs` and `dist/awanfs-x86_64-windows.exe`\n"),
                         [(1, "dist/awanfs-x86_64-windows.exe")])

    def test_an_allowed_path_passes(self):
        self.assertEqual(self.check("the old `benchmarks/s3_warp/` path\n"), [])

    def test_external_links_anchors_and_non_paths_are_not_checked(self):
        text = ("[site](https://example.com/x) [mail](mailto:a@b.c) [top](#status)\n"
                "`cargo test`, `server/<n>.rs`, `dist/*.exe`, `--flag`\n")
        self.assertEqual(self.check(text), [])

    def test_fenced_code_is_skipped(self):
        self.assertEqual(self.check("```\n[gone](MISSING.md) `dist/nothing`\n```\n"), [])

    def test_the_main_entry_reports_and_exits_1(self):
        md = os.path.join(self.root, "bad.md")
        with open(md, "w", encoding="utf-8") as fh:
            fh.write("[gone](MISSING.md)\n")
        self.assertEqual(cdl.main([md]), 1)


if __name__ == "__main__":
    unittest.main()
