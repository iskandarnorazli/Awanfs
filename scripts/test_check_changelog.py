"""Tests for check_changelog.py and check_release_version.py (#650). Run: python3 scripts/test_check_changelog.py"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_changelog as cc  # noqa: E402
import check_release_version as rv  # noqa: E402

SERVER = ["server/src/s3_api.rs"]
LINE = ["- Bucket logging stores its setting (#153)."]


class ChangelogRule(unittest.TestCase):
    def test_server_change_without_changelog_fails(self):
        self.assertEqual(cc.check(SERVER, set(), [], False), [cc.RULE])

    def test_server_change_with_changelog_passes(self):
        self.assertEqual(cc.check(SERVER + ["CHANGELOG.md"], set(), LINE, False), [])

    def test_no_changelog_label_passes(self):
        self.assertEqual(cc.check(SERVER, {"no-changelog"}, [], False), [])

    def test_docs_only_change_passes(self):
        self.assertEqual(cc.check(["docs/configuration.md", "README.md"], set(), [], False), [])

    def test_a_line_without_an_issue_number_fails(self):
        p = cc.check(SERVER + ["CHANGELOG.md"], set(), ["- Faster GETs."], False)
        self.assertEqual(len(p), 1)
        self.assertIn("names no issue", p[0])

    def test_each_visible_path_needs_a_line(self):
        for path in ["server/Cargo.toml", "Dockerfile", "deploy/awanfs.example.toml", "server/src/main.rs"]:
            self.assertEqual(cc.check([path], set(), [], False), [cc.RULE], path)
        for path in ["server/tests/x.rs", "scripts/x.py", ".github/workflows/ci.yml", "features.toml"]:
            self.assertEqual(cc.check([path], set(), [], False), [], path)

    def test_a_changed_flag_in_features_toml_needs_a_line(self):
        self.assertEqual(cc.check(["features.toml"], set(), [], True), [cc.RULE])

    def test_headings_and_blank_lines_are_not_entries(self):
        self.assertEqual(cc.entry_lines(["## [Unreleased]", "", "### Added", "- x (#1)"]), ["- x (#1)"])

    def test_an_entry_may_name_its_issue_on_a_continuation_line(self):
        added = ["- A long entry that wraps", "  onto a second line (#42).", "- Another one", "  without a number."]
        self.assertEqual(cc.entry_lines(added), ["- A long entry that wraps onto a second line (#42).", "- Another one without a number."])
        p = cc.check(SERVER, set(), added, False)
        self.assertEqual(len(p), 1, p)
        self.assertIn("Another one", p[0])


CHANGELOG = """# Changelog

## [Unreleased]

### Added
- Something new (#700).

## [0.1.0]

### Added
- The server (#1).

## [0.0.9] - 2026-01-01
"""


class ReleaseVersion(unittest.TestCase):
    def test_tag_cargo_and_changelog_agree(self):
        self.assertEqual(rv.check("v0.1.0", '[package]\nname = "awanfs"\nversion = "0.1.0"\n', CHANGELOG), [])

    def test_a_tag_ahead_of_cargo_and_changelog_fails(self):
        p = rv.check("v0.2.0", '[package]\nname = "awanfs"\nversion = "0.1.0"\n', CHANGELOG)
        self.assertEqual(len(p), 2, p)

    def test_a_tag_without_v_fails(self):
        self.assertTrue(rv.check("0.1.0", 'version = "0.1.0"\n', CHANGELOG))

    def test_release_notes_are_the_top_entry(self):
        self.assertEqual(rv.notes(CHANGELOG, "0.1.0").strip(), "### Added\n- The server (#1).")

    def test_prepare_moves_unreleased_under_the_version(self):
        out = rv.prepare(CHANGELOG, "0.2.0", "2026-12-24")
        self.assertIn("## [Unreleased]\n\n## [0.2.0] - 2026-12-24\n\n### Added\n- Something new (#700).", out)
        self.assertEqual(rv.top_release(out), "0.2.0")

    def test_set_cargo_version_changes_only_the_package_version(self):
        cargo = '[package]\nname = "awanfs"\nversion = "0.1.0"\n\n[dependencies]\nfoo = { version = "1" }\n'
        out = rv.set_cargo_version(cargo, "0.2.0")
        self.assertIn('version = "0.2.0"', out)
        self.assertIn('foo = { version = "1" }', out)
        self.assertEqual(rv.cargo_version(out), "0.2.0")


if __name__ == "__main__":
    unittest.main()
