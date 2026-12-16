"""Unit and integration tests for scripts/run_doc_examples.py (#666)."""

from __future__ import annotations

import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

SCRIPTS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPTS_DIR)
sys.path.insert(0, SCRIPTS_DIR)

import run_doc_examples as rde  # noqa: E402


MOCK_SERVER_PY = """import http.server
import json
import os
import sys

args = sys.argv[1:]
port = 9000
if "--port" in args:
    port = int(args[args.index("--port") + 1])

count_file = os.environ.get("MOCK_SERVER_COUNT_FILE")
if count_file:
    with open(count_file, "a", encoding="utf-8") as fh:
        fh.write(f"started:{port}\\n")

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/_awanfs/health/ready":
            body = json.dumps({"ready": True}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def log_message(self, format, *args):
        return

srv = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
srv.serve_forever()
"""


class InfoStringParserTests(unittest.TestCase):
    def test_valid_runnable_display_and_norun_markers(self):
        cases = [
            ("bash run id=qs-cli needs=server os=linux", ("bash", "run", "qs-cli", ("server",), "linux", 120)),
            ("powershell run id=win-cli needs=server,sse os=windows timeout=45", ("powershell", "run", "win-cli", ("server", "sse"), "windows", 45)),
            ("python run id=py-ex needs=tls os=any", ("python", "run", "py-ex", ("tls",), "any", 120)),
            ("typescript run id=ts-ex needs=server os=linux", ("typescript", "run", "ts-ex", ("server",), "linux", 120)),
            ("go run id=go-ex needs=server os=linux", ("go", "run", "go-ex", ("server",), "linux", 120)),
            ("rust run id=rs-ex needs=server os=linux", ("rust", "run", "rs-ex", ("server",), "linux", 120)),
            ("sh run", ("sh", "run", "page-L12", ("none",), "any", 120)),
            ("text", ("text", "display", "page-L12", (), "any", 120)),
            ("bash norun: requires second MinIO server", ("bash", "norun", "page-L12", (), "any", 120)),
            ("toml norun: IAM config snippet", ("toml", "norun", "page-L12", (), "any", 120)),
        ]
        for info, expected in cases:
            with self.subTest(info=info):
                parsed = rde.parse_info_string(info, "page.md", 12)
                self.assertEqual(parsed[:2], expected[:2])
                self.assertEqual(parsed[2], expected[2])
                self.assertEqual(parsed[3], expected[3])
                self.assertEqual(parsed[4], expected[4])
                self.assertEqual(parsed[5], expected[5])

    def test_rejects_unmarked_and_invalid_info_strings(self):
        bad_cases = [
            "",
            "bash",
            "python",
            "powershell",
            "toml",
            "ini",
            "bash norun:",
            "bash run norun: cannot be both",
            "sql run id=bad",
            "bash run os=macos",
            "bash run needs=cluster",
            "bash run timeout=0",
            "bash run unknown=1",
            "bash run straytoken",
        ]
        for info in bad_cases:
            with self.subTest(info=info):
                with self.assertRaises(ValueError):
                    rde.parse_info_string(info, "bad.md", 7)


class BlockExtractionAndPlaceholderTests(unittest.TestCase):
    def test_extracts_blocks_with_line_numbers_and_ignores_nested_fences(self):
        md = (
            "# Title\n\n"
            "````markdown norun: nested example\n"
            "```bash\n"
            "echo nested\n"
            "```\n"
            "````\n\n"
            "```python run id=step-1 needs=server os=any\n"
            "print('ok')\n"
            "```\n"
        )
        blocks = rde.extract_doc_blocks(md, "sample.md")
        self.assertEqual(len(blocks), 2)
        self.assertEqual(blocks[0].kind, "norun")
        self.assertEqual(blocks[0].start_line, 3)
        self.assertEqual(blocks[0].reason, "nested example")
        self.assertEqual(blocks[1].kind, "run")
        self.assertEqual(blocks[1].block_id, "step-1")
        self.assertEqual(blocks[1].start_line, 9)

    def test_extract_refuses_unmarked_block(self):
        md = "# Bad\n\n```bash\necho oops\n```\n"
        with self.assertRaises(ValueError) as ctx:
            rde.extract_doc_blocks(md, "unmarked.md")
        self.assertIn("unmarked.md:3", str(ctx.exception))

    def test_extract_handles_list_indented_fence_and_dedents_body(self):
        md = (
            "  2. Step two:\n"
            "     ```python run id=indented-step needs=none os=any\n"
            "     x = 1 + 1\n"
            "     assert x == 2\n"
            "     ```\n"
        )
        blocks = rde.extract_doc_blocks(md, "list.md")
        self.assertEqual(len(blocks), 1)
        self.assertEqual(blocks[0].start_line, 2)
        self.assertEqual(blocks[0].code, "x = 1 + 1\nassert x == 2")

    def test_placeholder_substitution_and_port_rewrite(self):
        src = "aws --endpoint-url <endpoint> s3 mb s3://<bucket>\n# http://127.0.0.1:9000/<key>"
        out = rde.substitute_placeholders(src, port=19000)
        self.assertNotIn("<endpoint>", out)
        self.assertNotIn("<bucket>", out)
        self.assertNotIn("<key>", out)
        self.assertIn("http://127.0.0.1:19000", out)
        self.assertNotIn("127.0.0.1:9000", out)


class FixtureExecutionTests(unittest.TestCase):
    def _write_mock_server_wrapper(self, tmpdir: str) -> str:
        srv_py = os.path.join(tmpdir, "mock_server.py")
        with open(srv_py, "w", encoding="utf-8") as fh:
            fh.write(MOCK_SERVER_PY)
        if sys.platform == "win32":
            wrapper = os.path.join(tmpdir, "mock_awanfs.cmd")
            with open(wrapper, "w", encoding="utf-8") as fh:
                fh.write(f'@echo off\n"{sys.executable}" "{srv_py}" %*\n')
            return wrapper
        wrapper = os.path.join(tmpdir, "mock_awanfs.sh")
        with open(wrapper, "w", encoding="utf-8") as fh:
            fh.write(f'#!/usr/bin/env sh\nexec "{sys.executable}" "{srv_py}" "$@"\n')
        os.chmod(wrapper, 0o755)
        return wrapper

    def test_passing_norun_shared_state_and_fresh_server_per_page(self):
        with tempfile.TemporaryDirectory() as tmp:
            wrapper = self._write_mock_server_wrapper(tmp)
            count_file = os.path.join(tmp, "server_starts.txt")
            old_env = os.environ.get("MOCK_SERVER_COUNT_FILE")
            os.environ["MOCK_SERVER_COUNT_FILE"] = count_file
            try:
                p1 = os.path.join(tmp, "page1.md")
                with open(p1, "w", encoding="utf-8") as fh:
                    fh.write(
                        "# Page 1\n\n"
                        "```text\njust display\n```\n\n"
                        "```bash norun: requires second server\n"
                        "echo should not run\n"
                        "exit 99\n"
                        "```\n\n"
                        "```python run id=p1-write needs=server os=any\n"
                        "import os, urllib.request\n"
                        "with urllib.request.urlopen('http://127.0.0.1:9000/_awanfs/health/ready') as r:\n"
                        "    assert r.status == 200\n"
                        "with open('shared.txt', 'w', encoding='utf-8') as f:\n"
                        "    f.write('shared-state-ok')\n"
                        "```\n\n"
                        "```python run id=p1-read needs=server os=any\n"
                        "with open('shared.txt', encoding='utf-8') as f:\n"
                        "    assert f.read() == 'shared-state-ok'\n"
                        "```\n"
                    )

                p2 = os.path.join(tmp, "page2.md")
                with open(p2, "w", encoding="utf-8") as fh:
                    fh.write(
                        "# Page 2\n\n"
                        "```python run id=p2-fresh needs=server os=any\n"
                        "import os\n"
                        "assert not os.path.exists('shared.txt')\n"
                        "```\n"
                    )

                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = rde.main([
                        "--binary", wrapper,
                        "--port", "0",
                        "--os", "all",
                        p1, p2,
                    ])
                out = buf.getvalue()
                self.assertEqual(rc, 0, out)
                self.assertIn("page1.md:12 p1-write: ok", out)
                self.assertIn("page1.md:20 p1-read: ok", out)
                self.assertIn("page1.md:7 page1-L7: skip (requires second server)", out)
                self.assertIn("page2.md:3 p2-fresh: ok", out)

                with open(count_file, encoding="utf-8") as fh:
                    starts = [ln.strip() for ln in fh if ln.strip()]
                self.assertEqual(len(starts), 2, f"expected 1 fresh server per page, got {starts}")
            finally:
                if old_env is None:
                    os.environ.pop("MOCK_SERVER_COUNT_FILE", None)
                else:
                    os.environ["MOCK_SERVER_COUNT_FILE"] = old_env

    def test_failing_block_reports_page_line_id_and_stderr(self):
        with tempfile.TemporaryDirectory() as tmp:
            page = os.path.join(tmp, "failing.md")
            with open(page, "w", encoding="utf-8") as fh:
                fh.write(
                    "# Fail test\n\n"
                    "```python run id=bad-step needs=none os=any\n"
                    "import sys\n"
                    "sys.stderr.write('boom-on-stderr\\n')\n"
                    "sys.exit(3)\n"
                    "```\n"
                )
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = rde.main(["--os", "all", page])
            out = buf.getvalue()
            self.assertNotEqual(rc, 0)
            self.assertIn("failing.md:3 bad-step: FAIL", out)
            self.assertIn("boom-on-stderr", out)

    def test_shell_env_persists_across_blocks_on_same_page(self):
        with tempfile.TemporaryDirectory() as tmp:
            page = os.path.join(tmp, "envpage.md")
            if sys.platform == "win32":
                block_text = (
                    "# Env persistence\n\n"
                    "```powershell run id=set-env needs=none os=windows\n"
                    "$env:DOC_SHARED_TOKEN = 'secret-42'\n"
                    "```\n\n"
                    "```powershell run id=read-env needs=none os=windows\n"
                    "if ($env:DOC_SHARED_TOKEN -ne 'secret-42') { throw 'missing shared env' }\n"
                    "```\n"
                )
            else:
                block_text = (
                    "# Env persistence\n\n"
                    "```bash run id=set-env needs=none os=linux\n"
                    "export DOC_SHARED_TOKEN=secret-42\n"
                    "```\n\n"
                    "```bash run id=read-env needs=none os=linux\n"
                    '[ "$DOC_SHARED_TOKEN" = "secret-42" ]\n'
                    "```\n"
                )
            with open(page, "w", encoding="utf-8") as fh:
                fh.write(block_text)
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = rde.main(["--os", "auto", page])
            out = buf.getvalue()
            self.assertEqual(rc, 0, out)
            self.assertIn("envpage.md:3 set-env: ok", out)
            self.assertIn("envpage.md:7 read-env: ok", out)

    def test_unmarked_block_causes_nonzero_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            page = os.path.join(tmp, "unmarked.md")
            with open(page, "w", encoding="utf-8") as fh:
                fh.write("# Unmarked\n\n```bash\necho hi\n```\n")
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = rde.main(["--check-markers", page])
            out = buf.getvalue()
            self.assertNotEqual(rc, 0)
            self.assertIn("unmarked.md:3", out)

    def test_tail_text_surfaces_mid_output_cargo_failure(self):
        lines = [
            "running 2 tests",
            "test some_failing_test ... FAILED",
            "thread 'some_failing_test' panicked at server/tests/foo.rs:42:5:",
            "assertion `left == right` failed",
            "test result: FAILED. 1 passed; 1 failed; 0 ignored",
        ] + [f"test later_passing_test_{i} ... ok" for i in range(25)]
        summary = rde._tail_text("\n".join(lines))
        self.assertIn("test some_failing_test ... FAILED", summary)
        self.assertIn("panicked at server/tests/foo.rs:42:5:", summary)


class RepoDocsValidationTests(unittest.TestCase):
    def test_every_fenced_block_in_repo_docs_is_classified(self):
        blocks, errors = rde.collect_repo_blocks(["README.md", "docs"], root=REPO_ROOT)
        self.assertEqual(errors, [], f"unmarked or invalid doc blocks: {errors}")
        runnable = [b for b in blocks if b.kind == "run"]
        norun = [b for b in blocks if b.kind == "norun"]
        self.assertGreater(len(runnable), 0)
        self.assertGreater(len(norun), 0)


if __name__ == "__main__":
    unittest.main()
