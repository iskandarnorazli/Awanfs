"""Tests for scripts/verify_store_migrations.sh command extraction and execution tracking (#732).

    python3 scripts/test_verify_store_migrations.py
"""
import json
import os
import shutil
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "scripts", "verify_store_migrations.sh")
DOC = os.path.join(ROOT, "docs", "migrate-from-s3-stores.md")
STORES = ("garage", "seaweedfs", "rustfs")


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


class VerifyStoreMigrationsTests(unittest.TestCase):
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

    def test_extracts_per_store_commands_from_marker_blocks(self):
        doc = self.write_doc(
            "stores.md",
            "# Header\n"
            "```bash\n"
            "echo outside-before\n"
            "```\n\n"
            "<!-- awanfs:migrate-garage:start -->\n"
            "```bash\n"
            "# Garage comment\n"
            "echo garage-1\n\n"
            "rclone sync --metadata \\\n"
            "  garage:src awanfs:dst\n"
            "```\n"
            "<!-- awanfs:migrate-garage:end -->\n\n"
            "<!-- awanfs:migrate-seaweedfs:start -->\n"
            "```bash\n"
            "echo seaweedfs-1\n"
            "echo seaweedfs-2\n"
            "```\n"
            "<!-- awanfs:migrate-seaweedfs:end -->\n\n"
            "<!-- awanfs:migrate-rustfs:start -->\n"
            "```bash\n"
            "echo rustfs-1\n"
            "```\n"
            "<!-- awanfs:migrate-rustfs:end -->\n",
        )
        res_g = run_script("--extract", "garage", doc)
        self.assertEqual(res_g.returncode, 0, res_g.stderr + res_g.stdout)
        self.assertEqual(
            json.loads(res_g.stdout),
            ["echo garage-1", "rclone sync --metadata garage:src awanfs:dst"],
        )

        res_s = run_script("--extract", "seaweedfs", doc)
        self.assertEqual(res_s.returncode, 0, res_s.stderr + res_s.stdout)
        self.assertEqual(json.loads(res_s.stdout), ["echo seaweedfs-1", "echo seaweedfs-2"])

        res_r = run_script("--extract", "rustfs", doc)
        self.assertEqual(res_r.returncode, 0, res_r.stderr + res_r.stdout)
        self.assertEqual(json.loads(res_r.stdout), ["echo rustfs-1"])

    def test_extract_fails_when_markers_missing_empty_or_invalid_store(self):
        missing = self.write_doc(
            "missing.md",
            "<!-- awanfs:migrate-garage:start -->\n"
            "```bash\necho only-garage\n```\n"
            "<!-- awanfs:migrate-garage:end -->\n",
        )
        res = run_script("--extract", "seaweedfs", missing)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("marker", (res.stdout + res.stderr).lower())

        empty = self.write_doc(
            "empty.md",
            "<!-- awanfs:migrate-rustfs:start -->\n"
            "```bash\n# only comments\n```\n"
            "<!-- awanfs:migrate-rustfs:end -->\n",
        )
        res2 = run_script("--extract", "rustfs", empty)
        self.assertNotEqual(res2.returncode, 0)
        self.assertIn("no commands", (res2.stdout + res2.stderr).lower())

        bad_store = run_script("--extract", "unknownstore", missing)
        self.assertNotEqual(bad_store.returncode, 0)

    def test_check_executed_passes_when_all_commands_executed(self):
        doc = self.write_doc(
            "ok.md",
            "<!-- awanfs:migrate-garage:start -->\n"
            "```bash\n"
            "echo cmd-a\n"
            "echo cmd-b\n"
            "```\n"
            "<!-- awanfs:migrate-garage:end -->\n",
        )
        executed = os.path.join(self.dir, "executed.json")
        with open(executed, "w", encoding="utf-8") as fh:
            json.dump(["echo cmd-a", "echo cmd-b"], fh)
        res = run_script("--check-executed", "garage", doc, executed)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)

    def test_check_executed_fails_when_any_command_skipped_or_unexecuted(self):
        for store in STORES:
            doc = self.write_doc(
                f"unexec_{store}.md",
                f"<!-- awanfs:migrate-{store}:start -->\n"
                "```bash\n"
                "echo cmd-a\n"
                "echo cmd-b\n"
                "echo cmd-c\n"
                "```\n"
                f"<!-- awanfs:migrate-{store}:end -->\n",
            )
            executed = os.path.join(self.dir, f"executed_partial_{store}.json")
            with open(executed, "w", encoding="utf-8") as fh:
                json.dump(["echo cmd-a", "echo cmd-c"], fh)
            res = run_script("--check-executed", store, doc, executed)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("echo cmd-b", res.stdout + res.stderr)

    def test_run_block_executes_verbatim_and_fails_if_stopped_short(self):
        out_file = os.path.join(self.dir, "ran.txt").replace("\\", "/")
        doc_ok = self.write_doc(
            "run_ok.md",
            "<!-- awanfs:migrate-seaweedfs:start -->\n"
            "```bash\n"
            f'printf "one\\n" >> "{out_file}"\n'
            f'printf "two\\n" >> "{out_file}"\n'
            f'printf "three\\n" >> "{out_file}"\n'
            "```\n"
            "<!-- awanfs:migrate-seaweedfs:end -->\n",
        )
        res = run_script("--run-block", "seaweedfs", doc_ok)
        self.assertEqual(res.returncode, 0, res.stderr + res.stdout)
        with open(out_file, encoding="utf-8") as fh:
            self.assertEqual(fh.read().splitlines(), ["one", "two", "three"])

        doc_fail = self.write_doc(
            "run_fail.md",
            "<!-- awanfs:migrate-seaweedfs:start -->\n"
            "```bash\n"
            f'printf "before\\n" >> "{out_file}"\n'
            "false\n"
            f'printf "never\\n" >> "{out_file}"\n'
            "```\n"
            "<!-- awanfs:migrate-seaweedfs:end -->\n",
        )
        res_fail = run_script("--run-block", "seaweedfs", doc_fail)
        self.assertNotEqual(res_fail.returncode, 0)

    def test_repo_doc_has_valid_migrate_blocks_for_all_stores(self):
        self.assertTrue(os.path.isfile(DOC), f"missing {DOC}")
        for store in STORES:
            res = run_script("--extract", store, DOC)
            self.assertEqual(res.returncode, 0, f"{store}: {res.stderr + res.stdout}")
            cmds = json.loads(res.stdout)
            joined = "\n".join(cmds)
            self.assertGreaterEqual(len(cmds), 2, f"{store} has too few commands: {cmds}")
            self.assertIn("rclone sync", joined, f"{store} missing rclone sync")


if __name__ == "__main__":
    unittest.main()
