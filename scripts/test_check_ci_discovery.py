"""Self-tests for scripts/check_ci_discovery.py."""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_ci_discovery as c  # noqa: E402


class CiDiscoveryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self._write("server/fuzz/fuzz_targets/alpha.rs", "fn main() {}")
        self._write(
            ".github/workflows/fuzz.yml",
            "jobs:\n  fuzz:\n    strategy:\n      matrix:\n        target: [ alpha ]\n",
        )
        self._write(
            ".github/workflows/fuzz-rc.yml",
            "jobs:\n  fuzz:\n    strategy:\n      matrix:\n        target: [ alpha ]\n",
        )
        self._write("server/src/fsm.rs", "#[kani::proof]\nfn proof_a() {}\n")
        self._write(
            ".github/workflows/kani.yml",
            'on:\n  pull_request:\n    paths:\n      - "server/src/fsm.rs"\n      - "server/Cargo.toml"\n',
        )
        self._write("verification/tla/SpecA.tla", "---- MODULE SpecA ----\n====\n")
        self._write("verification/run_tlc.sh", "module=SpecA\n")

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, rel, text):
        full = os.path.join(self.root, rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as fh:
            fh.write(text)

    def test_clean_tree_passes(self):
        self.assertEqual(c.check_all(self.root), [])

    def test_detects_unlisted_fuzz_target_and_extra_target(self):
        self._write("server/fuzz/fuzz_targets/beta.rs", "fn main() {}")
        probs = c.check_all(self.root)
        self.assertTrue(any("fuzz.yml: missing fuzz target 'beta'" in p for p in probs))
        self.assertTrue(any("fuzz-rc.yml: missing fuzz target 'beta'" in p for p in probs))

    def test_detects_missing_kani_file_in_paths(self):
        self._write("server/src/extra.rs", "#[kani::proof]\nfn proof_extra() {}\n")
        probs = c.check_all(self.root)
        self.assertTrue(any("missing #[kani::proof] file 'server/src/extra.rs'" in p for p in probs))

    def test_detects_unwired_tla_module(self):
        self._write("verification/tla/SpecB.tla", "---- MODULE SpecB ----\n====\n")
        probs = c.check_all(self.root)
        self.assertTrue(any("missing TLA+ module 'SpecB.tla'" in p for p in probs))

    def test_detects_unindented_yaml_block_scalar(self):
        self._write(
            ".github/workflows/broken.yml",
            "jobs:\n  test:\n    steps:\n      - run: |\n          echo hi\nimport os\n",
        )
        probs = c.check_all(self.root)
        self.assertTrue(
            any("broken.yml" in p and ("invalid YAML" in p or "unindented line" in p) for p in probs),
            f"expected YAML error for broken.yml, got: {probs}",
        )

    def test_detects_unwired_v060_gates_and_security_tsan_drift(self):
        self._write("layers.json", "{}\n")
        self._write(".github/workflows/ci.yml", "jobs:\n  deploy-check:\n    steps: []\n")
        self._write(
            ".github/workflows/security.yml",
            "on:\n  pull_request:\n    paths:\n      - 'server/tests/stale_test.rs'\n"
            "jobs:\n  tsan:\n    steps:\n      - run: cargo test --test real_race_test\n",
        )
        probs = c.check_all(self.root)
        self.assertTrue(any("verify_layers.py" in p for p in probs), probs)
        self.assertTrue(any("real_race_test" in p for p in probs), probs)
        self.assertTrue(any("stale_test" in p for p in probs), probs)

    def test_detects_missing_or_incomplete_homebrew_workflow(self):
        self._write("packaging/homebrew/awanfs.rb", "class Awanfs < Formula\nend\n")
        probs = c.check_all(self.root)
        self.assertTrue(any("homebrew.yml: workflow file missing" in p for p in probs), probs)

        self._write(".github/workflows/homebrew.yml", "jobs:\n  hb:\n    runs-on: macos-latest\n")
        probs = c.check_all(self.root)
        self.assertTrue(any("brew audit --strict" in p for p in probs), probs)
        self.assertTrue(any("brew test" in p for p in probs), probs)

    def test_real_repo_passes(self):
        self.assertEqual(c.check_all(c.ROOT), [])


if __name__ == "__main__":
    unittest.main()
