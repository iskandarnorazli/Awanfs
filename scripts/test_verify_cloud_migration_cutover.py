"""Tests for scripts/verify_cloud_migration_cutover.sh command extraction, coverage, and doc invariants (#733).

    python3 scripts/test_verify_cloud_migration_cutover.py
"""
import json
import os
import shutil
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "scripts", "verify_cloud_migration_cutover.sh")
DOC = os.path.join(ROOT, "docs", "migrate-from-cloud-s3.md")
SUMMARY = os.path.join(ROOT, "docs", "SUMMARY.md")
PHASES = ("phase1", "phase2", "verify")


def find_bash() -> str:
    """Return a working bash executable on Linux, macOS, or Windows (Git Bash)."""
    if os.name == "nt":
        for candidate in (
            r"C:\Program Files\Git\bin\bash.exe",
            r"C:\Program Files\Git\usr\bin\bash.exe",
        ):
            if os.path.isfile(candidate):
                return candidate
    found = shutil.which("bash")
    if found:
        return found
    raise RuntimeError("bash executable not found")


BASH = find_bash()


def run_script(*args: str, env=None) -> subprocess.CompletedProcess:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    script_arg = SCRIPT.replace("\\", "/") if os.name == "nt" else SCRIPT
    return subprocess.run(
        [BASH, script_arg, *args],
        cwd=ROOT,
        env=merged_env,
        capture_output=True,
        text=True,
    )


class VerifyCloudMigrationCutoverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def write_doc(self, name: str, content: str) -> str:
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(content)
        return path

    def test_extracts_cutover_phase_commands_from_marker_blocks(self):
        doc = self.write_doc(
            "cutover.md",
            "# Cloud S3 Cutover\n"
            "```bash\n"
            "echo ignored-outside\n"
            "```\n\n"
            "<!-- awanfs:cutover-phase1:start -->\n"
            "```bash\n"
            "# Initial bulk sync\n"
            "echo p1-create-bucket\n\n"
            "rclone sync --metadata \\\n"
            "  cloud:src awanfs:dst\n"
            "```\n"
            "<!-- awanfs:cutover-phase1:end -->\n\n"
            "<!-- awanfs:cutover-phase2:start -->\n"
            "```bash\n"
            "rclone sync --metadata --delete-during cloud:src awanfs:dst\n"
            "echo p2-policy-sync\n"
            "```\n"
            "<!-- awanfs:cutover-phase2:end -->\n\n"
            "<!-- awanfs:cutover-verify:start -->\n"
            "```bash\n"
            "rclone check cloud:src awanfs:dst\n"
            "```\n"
            "<!-- awanfs:cutover-verify:end -->\n",
        )
        res1 = run_script("--extract", "phase1", doc)
        self.assertEqual(res1.returncode, 0, res1.stderr + res1.stdout)
        self.assertEqual(
            json.loads(res1.stdout),
            ["echo p1-create-bucket", "rclone sync --metadata cloud:src awanfs:dst"],
        )

        res2 = run_script("--extract", "phase2", doc)
        self.assertEqual(res2.returncode, 0, res2.stderr + res2.stdout)
        self.assertEqual(
            json.loads(res2.stdout),
            ["rclone sync --metadata --delete-during cloud:src awanfs:dst", "echo p2-policy-sync"],
        )

        res3 = run_script("--extract", "verify", doc)
        self.assertEqual(res3.returncode, 0, res3.stderr + res3.stdout)
        self.assertEqual(json.loads(res3.stdout), ["rclone check cloud:src awanfs:dst"])

    def test_extract_fails_when_markers_missing_empty_duplicate_or_invalid_phase(self):
        missing = self.write_doc(
            "missing.md",
            "<!-- awanfs:cutover-phase1:start -->\n"
            "```bash\necho only-phase1\n```\n"
            "<!-- awanfs:cutover-phase1:end -->\n",
        )
        res = run_script("--extract", "phase2", missing)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("marker", (res.stdout + res.stderr).lower())

        empty = self.write_doc(
            "empty.md",
            "<!-- awanfs:cutover-phase2:start -->\n"
            "```bash\n# commented out\n```\n"
            "<!-- awanfs:cutover-phase2:end -->\n",
        )
        res_empty = run_script("--extract", "phase2", empty)
        self.assertNotEqual(res_empty.returncode, 0)
        self.assertIn("no commands", (res_empty.stdout + res_empty.stderr).lower())

        dup = self.write_doc(
            "dup.md",
            "<!-- awanfs:cutover-phase1:start -->\n"
            "```bash\necho a\n```\n"
            "<!-- awanfs:cutover-phase1:start -->\n"
            "<!-- awanfs:cutover-phase1:end -->\n",
        )
        res_dup = run_script("--extract", "phase1", dup)
        self.assertNotEqual(res_dup.returncode, 0)
        self.assertIn("duplicate", (res_dup.stderr + res_dup.stdout).lower())

        unclosed = self.write_doc(
            "unclosed.md",
            "<!-- awanfs:cutover-verify:start -->\n"
            "```bash\necho oops\n"
            "<!-- awanfs:cutover-verify:end -->\n",
        )
        res_unclosed = run_script("--extract", "verify", unclosed)
        self.assertNotEqual(res_unclosed.returncode, 0)
        self.assertIn("unclosed", (res_unclosed.stderr + res_unclosed.stdout).lower())

        bad_phase = run_script("--extract", "phase99", missing)
        self.assertNotEqual(bad_phase.returncode, 0)
        self.assertTrue((bad_phase.stderr + bad_phase.stdout).strip())

    def test_check_executed_passes_when_all_commands_executed(self):
        doc = self.write_doc(
            "ok.md",
            "<!-- awanfs:cutover-phase2:start -->\n"
            "```bash\n"
            "echo delta-sync\n"
            "echo policy-sync\n"
            "```\n"
            "<!-- awanfs:cutover-phase2:end -->\n",
        )
        executed = os.path.join(self.dir, "executed.json")
        with open(executed, "w", encoding="utf-8") as fh:
            json.dump(["echo delta-sync", "echo policy-sync"], fh)
        res = run_script("--check-executed", "phase2", doc, executed)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)

    def test_check_executed_fails_when_any_command_skipped_or_unexecuted(self):
        for phase in PHASES:
            doc = self.write_doc(
                f"unexec_{phase}.md",
                f"<!-- awanfs:cutover-{phase}:start -->\n"
                "```bash\n"
                "echo cmd-1\n"
                "echo cmd-2-delta\n"
                "echo cmd-3\n"
                "```\n"
                f"<!-- awanfs:cutover-{phase}:end -->\n",
            )
            executed = os.path.join(self.dir, f"executed_partial_{phase}.json")
            with open(executed, "w", encoding="utf-8") as fh:
                json.dump(["echo cmd-1", "echo cmd-3"], fh)
            res = run_script("--check-executed", phase, doc, executed)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("echo cmd-2-delta", res.stdout + res.stderr)

    def test_run_block_executes_verbatim_and_fails_if_stopped_short(self):
        out_file = os.path.join(self.dir, "ran.txt").replace("\\", "/")
        doc_ok = self.write_doc(
            "run_ok.md",
            "<!-- awanfs:cutover-phase2:start -->\n"
            "```bash\n"
            f'printf "one\\n" >> "{out_file}"\n'
            f'printf "two\\n" >> "{out_file}"\n'
            "```\n"
            "<!-- awanfs:cutover-phase2:end -->\n",
        )
        res = run_script("--run-block", "phase2", doc_ok)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        with open(out_file, encoding="utf-8") as fh:
            self.assertEqual(fh.read().splitlines(), ["one", "two"])

        doc_fail = self.write_doc(
            "run_fail.md",
            "<!-- awanfs:cutover-phase2:start -->\n"
            "```bash\n"
            f'printf "before\\n" >> "{out_file}"\n'
            "false\n"
            f'printf "never\\n" >> "{out_file}"\n'
            "```\n"
            "<!-- awanfs:cutover-phase2:end -->\n",
        )
        res_fail = run_script("--run-block", "phase2", doc_fail)
        self.assertNotEqual(res_fail.returncode, 0)

    def test_repo_doc_has_valid_two_phase_cutover_blocks_and_provider_coverage(self):
        self.assertTrue(os.path.isfile(DOC), f"missing {DOC}")
        with open(DOC, encoding="utf-8") as fh:
            doc_text = fh.read()
        for provider in ("AWS S3", "Cloudflare R2", "Backblaze B2", "DigitalOcean Spaces", "Wasabi"):
            self.assertIn(provider, doc_text, f"missing provider {provider} in {DOC}")
        for topic in ("SSE-S3", "SSE-KMS", "rollback"):
            self.assertIn(topic.lower(), doc_text.lower(), f"missing {topic} guidance in {DOC}")

        with open(SUMMARY, encoding="utf-8") as fh:
            summary_text = fh.read()
        self.assertIn("migrate-from-cloud-s3.md", summary_text)

        p1 = run_script("--extract", "phase1", DOC)
        self.assertEqual(p1.returncode, 0, p1.stderr + p1.stdout)
        p1_cmds = json.loads(p1.stdout)
        p1_joined = "\n".join(p1_cmds)
        self.assertIn("rclone sync", p1_joined)
        self.assertIn("--metadata", p1_joined)

        p2 = run_script("--extract", "phase2", DOC)
        self.assertEqual(p2.returncode, 0, p2.stderr + p2.stdout)
        p2_cmds = json.loads(p2.stdout)
        self.assertGreaterEqual(len(p2_cmds), 2, "phase2 must include delta sync plus policy/lifecycle commands")
        self.assertIn("--delete-during", doc_text)

        pv = run_script("--extract", "verify", DOC)
        self.assertEqual(pv.returncode, 0, pv.stderr + pv.stdout)
        pv_cmds = json.loads(pv.stdout)
        pv_joined = "\n".join(pv_cmds)
        self.assertGreaterEqual(len(pv_cmds), 1)
        self.assertTrue(
            "rclone check" in pv_joined or "head-object" in pv_joined,
            f"verify block missing verification commands: {pv_cmds}",
        )


if __name__ == "__main__":
    unittest.main()
