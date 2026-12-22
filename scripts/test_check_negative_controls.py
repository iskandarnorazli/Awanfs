"""Self-tests for scripts/check_negative_controls.py."""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_negative_controls as c  # noqa: E402


class NegativeControlsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, name, content):
        path = os.path.join(self.root, name)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(content)
        return path

    def test_flags_bare_is_err_and_prop_assert(self):
        p = self.write(
            "bad.rs",
            '#[test]\nfn t() {\n    assert!(foo().is_err());\n    prop_assert!(bar().is_err());\n}\n',
        )
        probs = c.check_file(p, rel_root=self.root)
        self.assertEqual(len(probs), 2)
        self.assertIn("bad.rs:3:", probs[0])
        self.assertIn("bad.rs:4:", probs[1])

    def test_accepts_exact_variant_and_expect_err_checks(self):
        p = self.write(
            "good.rs",
            '#[test]\nfn t() {\n'
            '    assert!(matches!(foo(), Err(MyErr::BadInput)));\n'
            '    let err = bar().expect_err("must reject");\n'
            '    assert!(err.contains("bad"));\n'
            '}\n',
        )
        self.assertEqual(c.check_file(p, rel_root=self.root), [])

    def test_flags_unchecked_status_failure_and_accepts_stderr_checked(self):
        p_bad = self.write(
            "cli_bad.rs",
            '#[test]\nfn t() {\n    let out = cmd.output().unwrap();\n'
            '    assert!(!out.status.success(), "must fail");\n}\n',
        )
        probs = c.check_file(p_bad, rel_root=self.root)
        self.assertEqual(len(probs), 1)
        self.assertIn("!status.success()", probs[0])

        p_ok = self.write(
            "cli_ok.rs",
            '#[test]\nfn t() {\n    let out = cmd.output().unwrap();\n'
            '    assert!(!out.status.success(), "must fail");\n'
            '    assert!(String::from_utf8_lossy(&out.stderr).contains("duplicate"));\n}\n',
        )
        self.assertEqual(c.check_file(p_ok, rel_root=self.root), [])

    def test_allow_comment_exempts_line(self):
        p = self.write(
            "exempt.rs",
            '#[test]\nfn t() {\n    assert!(net().is_err()); // allow-bare-err: os-dependent socket error\n}\n',
        )
        self.assertEqual(c.check_file(p, rel_root=self.root), [])

    def test_flags_multiline_and_assert_eq_true_is_err(self):
        p = self.write(
            "multi.rs",
            '#[test]\nfn t() {\n'
            '    assert!(\n'
            '        foo()\n'
            '            .is_err(),\n'
            '        "must fail"\n'
            '    );\n'
            '    assert_eq!(bar().is_err(), true);\n'
            '    assert_ne!(baz().is_err(), false);\n'
            '    assert!(!qux().is_err());\n'
            '}\n',
        )
        probs = c.check_file(p, rel_root=self.root)
        # Lines 3, 8, 9 are bare is_err() assertions; `!qux().is_err()` is checking Ok, though still prefer is_ok().
        self.assertTrue(any("multi.rs:3:" in x for x in probs), probs)
        self.assertTrue(any("multi.rs:8:" in x for x in probs), probs)
        self.assertTrue(any("multi.rs:9:" in x for x in probs), probs)


if __name__ == "__main__":
    unittest.main()
