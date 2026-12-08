"""Tests for scripts/build_site.py (#778): subdir repo links, chapter links, and Home pill.

    python3 scripts/test_build_site.py
"""
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_site  # noqa: E402


REPO_BASE = "https://github.com/iskandarnorazli/Awanfs"


def make_page(main_html: str) -> str:
    return (
        "<!DOCTYPE html>\n"
        '<html lang="en">\n'
        "  <body>\n"
        '    <div class="menu-bar">\n'
        '      <div class="right-buttons"></div>\n'
        "    </div>\n"
        f"    <main>{main_html}</main>\n"
        "  </body>\n"
        "</html>\n"
    )


class TestBuildSite(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        self.book_dir = os.path.join(self.root, "book")
        self.site_src = os.path.join(self.root, "site")
        self.assets_src = os.path.join(self.root, "docs", "assets")
        self.dist_dir = os.path.join(self.root, "site-dist")

        os.makedirs(self.site_src, exist_ok=True)
        os.makedirs(self.assets_src, exist_ok=True)
        os.makedirs(self.book_dir, exist_ok=True)

        self._write("site/index.html", '<html><head><link rel="icon" href="favicon.svg"></head><body></body></html>\n')
        self._write("site/favicon.svg", "<svg></svg>\n")
        bench_payload = {
            "sources": {"multistore-47664674400": {"run_id": "47664674400"}},
            "records": [{"op": "PUT"}],
        }
        self._write(
            "docs/assets/bench-data.js",
            f"window.AWANFS_BENCH_DATA = {json.dumps(bench_payload)};\n",
        )

        self.repo_files = [
            "Dockerfile",
            ".github/workflows/docker.yml",
            "deploy/prometheus/alerts.yml",
            "deploy/grafana/awanfs-dashboard.json",
            "deploy/compose/.env.example",
            "deploy/compose/docker-compose.yml",
            "deploy/compose/README.md",
            "deploy/systemd/awanfs.service",
            "features.toml",
            "server/src/error.rs",
        ]
        for rel in self.repo_files:
            self._write(rel, f"# {rel}\n")

        self.tracked_dirs = {".github", ".github/workflows", "deploy", "deploy/compose", "server", "server/src"}

        self._write(
            "book/index.html",
            make_page(
                '<a href="docs/configuration.html">config</a> '
                '<a href="ARCHITECTURE.html">arch</a> '
                '<a href="deploy/compose/README.html">compose</a> '
                '<a href="configuration.html">config2</a>'
            ),
        )
        for chap in build_site.REDIRECT_CHAPTERS:
            if chap != "configuration.html":
                self._write(f"book/{chap}", make_page(f"<p>{chap}</p>"))
        self._write("book/configuration.html", make_page('<a href="../Dockerfile">docker</a>'))
        self._write("book/how-to/backup.html", make_page("<p>backup</p>"))
        self._write(
            "book/how-to/sample.html",
            make_page(
                '<a href="../../Dockerfile">dockerfile</a> '
                '<a href="../../.github/workflows/docker.yml">workflow</a> '
                '<a href="../../deploy/prometheus/alerts.yml">alerts</a> '
                '<a href="../../deploy/grafana/awanfs-dashboard.json">grafana</a> '
                '<a href="../../deploy/compose/.env.example">env</a> '
                '<a href="../../deploy/compose/docker-compose.yml">compose-yml</a> '
                '<a href="../../deploy/compose/README.html">compose-readme</a> '
                '<a href="../../deploy/systemd/awanfs.service">systemd</a> '
                '<a href="../configuration.html">config</a> '
                '<a href="../configuration.html#env">config-env</a> '
                '<a href="backup.html">backup</a> '
                '<a href="../../README.html">root-readme</a> '
                '<a href="../README.html#top">parent-readme</a>'
            ),
        )
        self._write(
            "book/reference/settings.html",
            make_page(
                '<a href="../../features.toml">features</a> '
                '<a href="../../server/src/error.rs#L10-L20">error</a> '
                '<a href="../configuration.html">config</a>'
            ),
        )

        patcher = mock.patch.multiple(
            build_site,
            ROOT=self.root,
            BOOK_DIR=self.book_dir,
            SITE_SRC=self.site_src,
            ASSETS_SRC=self.assets_src,
            DIST_DIR=self.dist_dir,
            git_tracked=lambda: (set(self.repo_files), set(self.tracked_dirs)),
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def _write(self, rel: str, content: str):
        path = os.path.join(self.root, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(content)

    def _read_dist(self, rel: str) -> str:
        path = os.path.join(self.dist_dir, *rel.split("/"))
        with open(path, encoding="utf-8") as fh:
            return fh.read()

    def _run_build(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            build_site.build_dist()
            rc = build_site.polish_and_check()
        return rc, buf.getvalue()

    def test_nested_how_to_links_and_home_pill(self):
        rc, out = self._run_build()
        self.assertEqual(rc, 0, msg=out)

        sample = self._read_dist("docs/how-to/sample.html")
        self.assertIn(f'href="{REPO_BASE}/blob/main/Dockerfile"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/.github/workflows/docker.yml"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/prometheus/alerts.yml"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/grafana/awanfs-dashboard.json"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/compose/.env.example"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/compose/docker-compose.yml"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/compose/README.md"', sample)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/systemd/awanfs.service"', sample)
        self.assertIn('href="../configuration.html"', sample)
        self.assertNotIn('href="configuration.html"', sample)
        self.assertIn('href="../configuration.html#env"', sample)
        self.assertIn('href="backup.html"', sample)
        self.assertIn('href="../index.html"', sample)
        self.assertIn('href="../index.html#top"', sample)
        self.assertIn('<a href="../../" class="awan-home-link"', sample)

    def test_reference_subdir_links_preserve_suffix(self):
        rc, out = self._run_build()
        self.assertEqual(rc, 0, msg=out)

        settings = self._read_dist("docs/reference/settings.html")
        self.assertIn(f'href="{REPO_BASE}/blob/main/features.toml"', settings)
        self.assertIn(f'href="{REPO_BASE}/blob/main/server/src/error.rs#L10-L20"', settings)
        self.assertIn('href="../configuration.html"', settings)
        self.assertIn('<a href="../../" class="awan-home-link"', settings)

    def test_depth_zero_links_and_home_pill(self):
        rc, out = self._run_build()
        self.assertEqual(rc, 0, msg=out)

        index = self._read_dist("docs/index.html")
        self.assertIn('<a href="../" class="awan-home-link"', index)
        self.assertIn('href="configuration.html"', index)
        self.assertIn('href="architecture.html"', index)
        self.assertIn(f'href="{REPO_BASE}/blob/main/deploy/compose/README.md"', index)

        config = self._read_dist("docs/configuration.html")
        self.assertIn(f'href="{REPO_BASE}/blob/main/Dockerfile"', config)

    def test_deep_subdir_and_directory_link(self):
        self._write(
            "book/a/b/deep.html",
            make_page(
                '<a href="../../../Dockerfile">docker</a> '
                '<a href="../../../deploy/compose/">compose-dir</a> '
                '<a href="../../../README.html">readme</a> '
                '<a href="../../configuration.html">config</a>'
            ),
        )
        rc, out = self._run_build()
        self.assertEqual(rc, 0, msg=out)

        deep = self._read_dist("docs/a/b/deep.html")
        self.assertIn('<a href="../../../" class="awan-home-link"', deep)
        self.assertIn(f'href="{REPO_BASE}/blob/main/Dockerfile"', deep)
        self.assertIn(f'href="{REPO_BASE}/tree/main/deploy/compose"', deep)
        self.assertIn('href="../../index.html"', deep)
        self.assertIn('href="../../configuration.html"', deep)

    def test_broken_links_are_reported(self):
        self._write(
            "book/how-to/broken.html",
            make_page(
                '<a href="../../does-not-exist.txt">missing</a> '
                '<a href="../../../../README.html">escaped</a>'
            ),
        )
        rc, out = self._run_build()
        self.assertEqual(rc, 1, msg=out)
        self.assertIn("BROKEN: docs/how-to/broken.html -> ../../does-not-exist.txt", out)
        self.assertIn("BROKEN: docs/how-to/broken.html -> ../../../../README.html", out)

    def test_code_block_classes_strip_run_and_norun_metadata(self):
        self._write(
            "book/tutorial.html",
            make_page(
                '<pre><code class="language-bash norun: blocking foreground server process; run_doc_examples.py manages the page server">export A=1\n</code></pre>\n'
                '<pre><code class="language-powershell norun: blocking foreground server process; run_doc_examples.py manages the page server">$env:A = "1"\n</code></pre>\n'
                '<pre><code class="language-powershell run id=tutorial-windows-s3 needs=server os=windows">aws s3 ls\n</code></pre>\n'
                '<pre><code class="language-awan norun: hidden sidebar content">x\n</code></pre>\n'
                '<pre class="playground"><code class="language-rust run id=clients-rust needs=server os=linux ignore">fn main() {}\n</code></pre>\n'
                '<pre><code class="language-bash">echo ok\n</code></pre>'
            ),
        )
        rc, out = self._run_build()
        self.assertEqual(rc, 0, msg=out)

        tutorial = self._read_dist("docs/tutorial.html")
        tutorial_main = build_site.MAIN_RE.search(tutorial).group(1)
        self.assertIn('<pre><code class="language-bash">export A=1', tutorial_main)
        self.assertIn('<pre><code class="language-plaintext">$env:A = "1"', tutorial_main)
        self.assertIn('<pre><code class="language-plaintext">aws s3 ls', tutorial_main)
        self.assertIn('<pre><code class="language-plaintext">x', tutorial_main)
        self.assertIn('<pre class="playground"><code class="language-rust ignore">fn main() {}', tutorial_main)
        self.assertIn('<pre><code class="language-bash">echo ok', tutorial_main)
        for leaked in ("norun:", "page", "hidden", "language-powershell", "language-awan", "id=tutorial-windows-s3"):
            self.assertNotIn(leaked, tutorial_main)

    def test_unsanitized_code_class_audit_fails(self):
        self._write(
            "book/tutorial.html",
            make_page(
                '<pre><code class="language-bash norun: hidden page server">export A=1\n</code></pre>'
            ),
        )
        with mock.patch.object(build_site, "sanitize_code_block_classes", lambda html_text: html_text, create=True):
            rc, out = self._run_build()
        self.assertEqual(rc, 1, msg=out)
        self.assertIn("CODE_CLASS:", out)


if __name__ == "__main__":
    unittest.main()
