"""Tests for scripts/verify_minio_migration.sh command extraction and execution tracking (#665).

    python3 scripts/test_verify_minio_migration.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "scripts", "verify_minio_migration.sh")
DOC = os.path.join(ROOT, "docs", "migrate-from-minio.md")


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


class VerifyMinioMigrationTests(unittest.TestCase):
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

    def test_extracts_commands_from_marker_block(self):
        doc = self.write_doc(
            "mig.md",
            "# Header\n"
            "```bash\n"
            "echo outside-before\n"
            "```\n\n"
            "<!-- awanfs:migrate-block:start -->\n"
            "```bash\n"
            "# Comment line should be ignored\n"
            "echo first-cmd\n\n"
            "rclone sync --metadata \\\n"
            "  minio:mig-src awanfs:mig-dst\n"
            "aws --endpoint-url http://127.0.0.1:9000 s3api list-buckets\n"
            "```\n"
            "<!-- awanfs:migrate-block:end -->\n\n"
            "```bash\n"
            "echo outside-after\n"
            "```\n",
        )
        res = run_script("--extract", doc)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        cmds = json.loads(res.stdout)
        self.assertEqual(
            cmds,
            [
                "echo first-cmd",
                "rclone sync --metadata minio:mig-src awanfs:mig-dst",
                "aws --endpoint-url http://127.0.0.1:9000 s3api list-buckets",
            ],
        )

    def test_extract_fails_when_markers_missing_or_empty(self):
        missing = self.write_doc("missing.md", "```bash\necho nope\n```\n")
        res = run_script("--extract", missing)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("marker", (res.stdout + res.stderr).lower())

        empty = self.write_doc(
            "empty.md",
            "<!-- awanfs:migrate-block:start -->\n"
            "```bash\n# only comments\n```\n"
            "<!-- awanfs:migrate-block:end -->\n",
        )
        res2 = run_script("--extract", empty)
        self.assertNotEqual(res2.returncode, 0)
        self.assertIn("no commands", (res2.stdout + res2.stderr).lower())

    def test_check_executed_passes_when_all_commands_executed(self):
        doc = self.write_doc(
            "ok.md",
            "<!-- awanfs:migrate-block:start -->\n"
            "```bash\n"
            "echo cmd-a\n"
            "echo cmd-b\n"
            "```\n"
            "<!-- awanfs:migrate-block:end -->\n",
        )
        executed = os.path.join(self.dir, "executed.json")
        with open(executed, "w", encoding="utf-8") as fh:
            json.dump(["echo cmd-a", "echo cmd-b"], fh)
        res = run_script("--check-executed", doc, executed)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)

    def test_check_executed_fails_when_any_command_unexecuted(self):
        doc = self.write_doc(
            "unexec.md",
            "<!-- awanfs:migrate-block:start -->\n"
            "```bash\n"
            "echo cmd-a\n"
            "echo cmd-b\n"
            "echo cmd-c\n"
            "```\n"
            "<!-- awanfs:migrate-block:end -->\n",
        )
        executed = os.path.join(self.dir, "executed_partial.json")
        with open(executed, "w", encoding="utf-8") as fh:
            json.dump(["echo cmd-a", "echo cmd-c"], fh)
        res = run_script("--check-executed", doc, executed)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("echo cmd-b", res.stdout + res.stderr)

    def test_run_block_executes_verbatim_and_fails_if_stopped_short(self):
        out_file = os.path.join(self.dir, "ran.txt").replace("\\", "/")
        doc_ok = self.write_doc(
            "run_ok.md",
            "<!-- awanfs:migrate-block:start -->\n"
            "```bash\n"
            f'printf "one\\n" >> "{out_file}"\n'
            f'printf "two\\n" >> "{out_file}"\n'
            f'printf "three\\n" >> "{out_file}"\n'
            "```\n"
            "<!-- awanfs:migrate-block:end -->\n",
        )
        res = run_script("--run-block", doc_ok)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        with open(out_file, encoding="utf-8") as fh:
            self.assertEqual(fh.read().splitlines(), ["one", "two", "three"])

        doc_fail = self.write_doc(
            "run_fail.md",
            "<!-- awanfs:migrate-block:start -->\n"
            "```bash\n"
            f'printf "before\\n" >> "{out_file}"\n'
            "false\n"
            f'printf "never\\n" >> "{out_file}"\n'
            "```\n"
            "<!-- awanfs:migrate-block:end -->\n",
        )
        res_fail = run_script("--run-block", doc_fail)
        self.assertNotEqual(res_fail.returncode, 0)

    def test_repo_doc_has_valid_migrate_block(self):
        self.assertTrue(os.path.isfile(DOC), f"missing {DOC}")
        res = run_script("--extract", DOC)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        cmds = json.loads(res.stdout)
        joined = "\n".join(cmds)
        self.assertGreaterEqual(len(cmds), 4)
        self.assertIn("rclone sync", joined)
        self.assertIn("get-bucket-policy", joined)
        self.assertIn("put-bucket-policy", joined)
        self.assertIn("get-bucket-lifecycle-configuration", joined)
        self.assertIn("put-bucket-lifecycle-configuration", joined)


if __name__ == "__main__":
    unittest.main()
