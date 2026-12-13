"""Tests for scripts/render_s3_compat.py (#667).

    python3 scripts/test_render_s3_compat.py
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import render_s3_compat as r  # noqa: E402

FEATURES = [
    {"id": "objects", "name": "Objects", "status": "done", "issue": "#140", "area": "object-basics",
     "operations": ["PutObject", "GetObject"], "server_tests": ["a::b", "a::c"]},
    {"id": "multipart", "name": "Multipart uploads", "status": "partial", "issue": "#111", "area": "multipart",
     "operations": ["CreateMultipartUpload"]},
    {"id": "iam", "name": "Users and policies", "status": "partial", "issue": "#53"},
    {"id": "website", "name": "Static website hosting", "status": "planned", "issue": "#364"},
    {"id": "select", "name": "S3 Select", "status": "out-of-scope", "issue": "#164", "area": "s3-select",
     "decision": "https://github.com/o/r/issues/278#issuecomment-1"},
]

MAP = """# ceph s3-tests: the conformance map

| area | owner | design section | pass | fail | skip |
|---|---|---|---|---|---|
| object-basics | #140 | 6.7 | 29 | 0 | 0 |
| multipart | #111 | 6.4 | 30 | 2 | 1 |
| s3-select | out of scope | 9 | 0 | 12 | 0 |
"""

CHANGELOG = """# Changelog

## [Unreleased]

### Added
- Multipart copy (#111).

## [0.2.0] - 2027-01-10

### Added
- Users and policies (#53).

## [0.1.0] - 2026-12-20

### Added
- Objects and listing (#120-#145).
"""


class Render(unittest.TestCase):
    def page(self, feats=FEATURES, changelog=CHANGELOG):
        return r.render(feats, r.parse_area_counts(MAP), changelog)

    def row(self, page, name):
        return next(l for l in page.splitlines() if l.startswith(f"| {name} |"))

    def test_each_status_renders(self):
        page = self.page()
        self.assertIn("| supported |", self.row(page, "Objects"))
        self.assertIn("| partial |", self.row(page, "Multipart uploads"))
        self.assertIn("| not supported (planned, [#364](https://github.com/iskandarnorazli/Awanfs/issues/364)) |", self.row(page, "Static website hosting"))
        self.assertIn("out of scope", self.row(page, "S3 Select"))
        self.assertIn("1 supported, 2 partial, 1 not supported, 1 out of scope", page)

    def test_a_partial_row_says_what_is_missing(self):
        page = self.page()
        self.assertIn("2 ceph tests fail, 1 skipped", self.row(page, "Multipart uploads"))
        self.assertIn("29 / 0 / 0", self.row(page, "Objects"))

    def test_a_partial_row_without_failing_tests_names_its_issue(self):
        self.assertIn("what is missing: [#53](https://github.com/iskandarnorazli/Awanfs/issues/53)", self.row(self.page(), "Users and policies"))

    def test_an_out_of_scope_row_shows_its_decision(self):
        page = self.page()
        self.assertIn("[decision](https://github.com/o/r/issues/278#issuecomment-1)", self.row(page, "S3 Select"))
        self.assertIn("## Out of scope", page)

    def test_a_missing_decision_link_is_refused(self):
        feats = [dict(f) for f in FEATURES]
        del feats[-1]["decision"]
        with self.assertRaises(ValueError) as e:
            self.page(feats)
        self.assertIn("select", str(e.exception))

    def test_since_is_the_first_dated_release_that_names_the_issue(self):
        page = self.page()
        self.assertIn("| 0.1.0 |", self.row(page, "Objects"))  # #140 in the range #120-#145
        self.assertIn("| 0.2.0 |", self.row(page, "Users and policies"))
        self.assertIn("| unreleased |", self.row(page, "Multipart uploads"))  # only in [Unreleased]

    def test_an_undated_entry_is_not_a_release(self):
        page = self.page(changelog="## [Unreleased]\n\n## [0.1.0]\n\n- Objects (#140).\n")
        self.assertIn("| unreleased |", self.row(page, "Objects"))

    def test_the_page_names_its_sources_and_command(self):
        page = self.page()
        self.assertIn("python3 scripts/render_s3_compat.py", page)
        self.assertIn("Do not edit by hand", page)

    def test_tracking_issue_overrides_display_link_while_preserving_since(self):
        feats = [
            {"id": "iam", "name": "Users and policies", "status": "partial", "issue": "#53", "tracking_issue": "#803"},
            {"id": "anon", "name": "Anonymous edge", "status": "planned", "issue": "#122", "tracking_issue": "#123"},
        ]
        page = self.page(feats)
        iam_row = self.row(page, "Users and policies")
        self.assertIn("| 0.2.0 |", iam_row)
        self.assertIn("what is missing: [#803](https://github.com/iskandarnorazli/Awanfs/issues/803)", iam_row)
        self.assertNotIn("/issues/53", iam_row)

        anon_row = self.row(page, "Anonymous edge")
        self.assertIn("| 0.1.0 |", anon_row)
        self.assertIn("not supported (planned, [#123](https://github.com/iskandarnorazli/Awanfs/issues/123))", anon_row)
        self.assertNotIn("/issues/122", anon_row)


if __name__ == "__main__":
    unittest.main()
