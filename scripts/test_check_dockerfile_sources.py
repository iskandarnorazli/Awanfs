"""Tests for check_dockerfile_sources.py (#683). Run: python3 scripts/test_check_dockerfile_sources.py"""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_dockerfile_sources as cds  # noqa: E402


class Sources(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "server" / "src").mkdir(parents=True)
        (self.root / "server" / "src" / "main.rs").write_text("fn main() {}")
        (self.root / "server" / "Cargo.toml").write_text("")
        (self.root / "server" / "target").mkdir()
        (self.root / "server" / "target" / "x").write_text("")

    def tearDown(self):
        self.tmp.cleanup()

    def run_check(self, dockerfile, ignore=""):
        return cds.problems(dockerfile, self.root, ignore)

    def test_all_sources_present_passes(self):
        self.assertEqual(self.run_check("FROM x\nCOPY server/Cargo.toml ./server/\nCOPY server/src ./server/src\n"), [])

    def test_a_missing_directory_fails_with_its_line(self):
        p = self.run_check("FROM x\nCOPY server/src ./server/src\nCOPY server/include ./server/include\n")
        self.assertEqual(len(p), 1, p)
        self.assertTrue(p[0].startswith("Dockerfile:3: server/include does not exist"), p)

    def test_a_copy_from_a_stage_is_skipped(self):
        self.assertEqual(self.run_check("FROM x AS build\nFROM y\nCOPY --from=build /src/server/target/release/awanfs /usr/local/bin/awanfs\n"), [])

    def test_a_source_excluded_by_dockerignore_fails(self):
        p = self.run_check("FROM x\nCOPY server/target ./t\n", "**/target\n")
        self.assertEqual(len(p), 1, p)
        self.assertIn("excluded by .dockerignore", p[0])

    def test_a_glob_with_no_match_fails(self):
        p = self.run_check("FROM x\nCOPY server/*.lock ./server/\n")
        self.assertEqual(len(p), 1, p)
        self.assertIn("does not exist", p[0])

    def test_a_glob_with_a_match_passes(self):
        self.assertEqual(self.run_check("FROM x\nCOPY server/*.toml ./server/\n"), [])

    def test_json_form_continuations_flags_and_urls(self):
        df = 'FROM x\nCOPY --chown=1:1 \\\n  server/src \\\n  ./s\nCOPY ["server/Cargo.toml", "./c"]\nADD https://example.com/x.tar.gz /x\n'
        self.assertEqual(self.run_check(df), [])

    def test_a_negated_ignore_keeps_a_path(self):
        self.assertEqual(self.run_check("FROM x\nCOPY server/target ./t\n", "**/target\n!server/target/x\n"), [])

    def test_the_repository_dockerfile_passes(self):
        root = Path(__file__).resolve().parent.parent
        self.assertEqual(cds.main(["--root", str(root)]), 0)


if __name__ == "__main__":
    unittest.main()
