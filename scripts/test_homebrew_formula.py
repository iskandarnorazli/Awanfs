"""Validation and negative-control tests for the in-repo Homebrew formula (#658).

    python3 scripts/test_homebrew_formula.py

Verifies:
1. `packaging/homebrew/awanfs.rb` exists and passes `ruby -c` syntax checking.
2. Formula metadata, platform URLs, `using: :nounzip` on raw binaries, 64-hex SHA-256
   checksums, `service do`, `caveats`, `allow_network_access! :test`, and `test do`
   (version, start, `/_awanfs/health/ready`, SIGTERM stop) satisfy Homebrew strict rules.
3. `.github/workflows/homebrew.yml` runs on `macos-latest`, triggers on formula/workflow
   changes, and gates on `brew audit --strict`, `brew install`, `awanfs --version`, and
   `brew test`.
4. Negative controls confirm broken Ruby syntax, invalid checksums, missing `using: :nounzip`,
   insecure URLs, bad `desc`, redundant `version`, and missing `service`/`test` blocks are caught.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import List, Tuple

ROOT = Path(__file__).resolve().parent.parent
FORMULA_PATH = ROOT / "packaging" / "homebrew" / "awanfs.rb"
WORKFLOW_PATH = ROOT / ".github" / "workflows" / "homebrew.yml"

RELEASE_URL_RE = re.compile(
    r'url\s+"(https?://[^"]+)"(?:\s*,\s*\n?\s*(using:\s*:nounzip))?',
    re.MULTILINE,
)
URL_SHA_PAIR_RE = re.compile(
    r'url\s+"([^"]+)"(?:\s*,\s*\n?\s*using:\s*:nounzip)?\s*\n\s*sha256\s+"([^"]+)"',
    re.MULTILINE,
)
SEMVER_IN_URL_RE = re.compile(r"/releases/download/v(\d+\.\d+\.\d+)/([^/]+)$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def validate_formula_text(text: str, *, check_ruby: bool = True) -> List[str]:
    """Validate Homebrew formula Ruby text; return a list of problems (empty means valid)."""
    problems: List[str] = []

    if check_ruby and shutil.which("ruby"):
        with tempfile.NamedTemporaryFile("w", suffix=".rb", encoding="utf-8", delete=False) as tf:
            tf.write(text)
            tmp_path = tf.name
        try:
            res = subprocess.run(
                ["ruby", "-c", tmp_path],
                capture_output=True,
                text=True,
                check=False,
            )
            if res.returncode != 0:
                problems.append(f"ruby -c syntax error: {(res.stderr or res.stdout).strip()}")
        finally:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    if not re.search(r"^\s*class\s+Awanfs\s+<\s+Formula\b", text, re.MULTILINE):
        problems.append("formula must declare `class Awanfs < Formula`")

    desc_m = re.search(r'^\s*desc\s+"([^"]+)"\s*$', text, re.MULTILINE)
    if not desc_m:
        problems.append("formula must declare a double-quoted `desc`")
    else:
        desc = desc_m.group(1)
        if len(desc) > 80:
            problems.append(f"desc exceeds 80 characters ({len(desc)})")
        if desc.endswith("."):
            problems.append("desc must not end with a period")
        if re.match(r"^(?:A|An|The)\s+", desc):
            problems.append("desc must not begin with an article (A/An/The)")
        if desc.lower().startswith("awanfs"):
            problems.append("desc must not start with the formula name")

    if not re.search(
        r'^\s*homepage\s+"https://github\.com/iskandarnorazli/Awanfs"\s*$',
        text,
        re.MULTILINE,
    ):
        problems.append("homepage must point to https://github.com/iskandarnorazli/Awanfs")

    if not re.search(r'^\s*license\s+"Apache-2\.0"\s*$', text, re.MULTILINE):
        problems.append('license must be `"Apache-2.0"`')

    if re.search(r'^\s*version\s+"[^"]+"\s*$', text, re.MULTILINE):
        problems.append("redundant explicit `version` stanza (Homebrew scans version from GitHub release URL)")

    url_matches = list(RELEASE_URL_RE.finditer(text))
    pair_matches = list(URL_SHA_PAIR_RE.finditer(text))
    if len(url_matches) < 3:
        problems.append(f"expected at least 3 platform release URLs, found {len(url_matches)}")
    if len(pair_matches) != len(url_matches):
        problems.append(
            f"every url must be immediately followed by a sha256 ({len(pair_matches)} pairs for {len(url_matches)} urls)"
        )

    versions = set()
    assets = set()
    shas: List[Tuple[str, str]] = []
    for m in url_matches:
        url, nounzip = m.group(1), m.group(2)
        if not url.startswith("https://github.com/iskandarnorazli/Awanfs/releases/download/"):
            problems.append(f"url must use HTTPS GitHub Releases URL: {url}")
            continue
        vm = SEMVER_IN_URL_RE.search(url)
        if not vm:
            problems.append(f"url does not match /releases/download/vX.Y.Z/<asset>: {url}")
            continue
        ver, asset = vm.group(1), vm.group(2)
        versions.add(ver)
        assets.add(asset)
        is_archive = asset.endswith((".tar.gz", ".tgz", ".zip", ".tar.xz"))
        if not is_archive and not nounzip:
            problems.append(f"raw binary url must specify `using: :nounzip`: {asset}")

    if len(versions) > 1:
        problems.append(f"all platform URLs must share one release version, got: {sorted(versions)}")

    required_assets = {
        "awanfs-aarch64-apple-darwin",
        "awanfs-aarch64-unknown-linux-musl",
        "awanfs-x86_64-unknown-linux-musl",
    }
    missing_assets = sorted(required_assets - assets)
    if missing_assets:
        problems.append(f"missing required release binary assets: {missing_assets}")

    seen_shas = set()
    for m in pair_matches:
        url, sha = m.group(1), m.group(2)
        if not SHA256_RE.match(sha):
            problems.append(f"invalid sha256 for {url}: {sha!r}")
        elif sha in seen_shas:
            problems.append(f"duplicate sha256 across distinct assets: {sha}")
        seen_shas.add(sha)
        shas.append((url, sha))

    for required_block in ("on_macos do", "on_linux do", "def install", "service do", "test do"):
        if required_block not in text:
            problems.append(f"missing required block `{required_block}`")

    if "allow_network_access! :test" not in text:
        problems.append("missing `allow_network_access! :test` required for loopback health test in Homebrew sandbox")

    service_m = re.search(r"^\s*service\s+do\b(.*?)^\s*end\b", text, re.MULTILINE | re.DOTALL)
    if service_m:
        svc = service_m.group(1)
        if 'opt_bin/"awanfs"' not in svc:
            problems.append('service block must invoke `opt_bin/"awanfs"`')
        if "--data-dir" not in svc:
            problems.append("service block must pass `--data-dir`")
        if "log_path" not in svc or "error_log_path" not in svc:
            problems.append("service block must set `log_path` and `error_log_path`")

    test_m = re.search(r"^\s*test\s+do\b(.*?)^\s*end\b", text, re.MULTILINE | re.DOTALL)
    if test_m:
        tst = test_m.group(1)
        if "--version" not in tst:
            problems.append("test block must check `awanfs --version`")
        if "/_awanfs/health/ready" not in tst:
            problems.append("test block must verify `/_awanfs/health/ready`")
        if 'Process.kill("TERM"' not in tst:
            problems.append('test block must stop the server with `Process.kill("TERM", ...)`')

    return problems


def validate_workflow_text(text: str) -> List[str]:
    """Validate `.github/workflows/homebrew.yml` structure and gate steps."""
    problems: List[str] = []
    if "runs-on: macos-latest" not in text:
        problems.append("homebrew workflow must run on `macos-latest`")
    if "packaging/homebrew/**" not in text:
        problems.append("homebrew workflow must trigger on `packaging/homebrew/**`")
    if "brew audit --strict" not in text:
        problems.append("homebrew workflow must run `brew audit --strict`")
    if "brew install" not in text or "--build-from-source" not in text:
        problems.append("homebrew workflow must run `brew install ... --build-from-source`")
    if "--version" not in text:
        problems.append("homebrew workflow must check `awanfs --version`")
    if "brew test" not in text:
        problems.append("homebrew workflow must run `brew test`")
    return problems


class HomebrewFormulaTest(unittest.TestCase):
    def test_formula_file_exists_and_is_valid(self) -> None:
        self.assertTrue(FORMULA_PATH.is_file(), f"missing formula at {FORMULA_PATH}")
        text = FORMULA_PATH.read_text(encoding="utf-8")
        problems = validate_formula_text(text)
        self.assertEqual(problems, [], f"formula validation problems: {problems}")

    def test_workflow_file_exists_and_is_valid(self) -> None:
        self.assertTrue(WORKFLOW_PATH.is_file(), f"missing workflow at {WORKFLOW_PATH}")
        text = WORKFLOW_PATH.read_text(encoding="utf-8")
        problems = validate_workflow_text(text)
        self.assertEqual(problems, [], f"workflow validation problems: {problems}")

    def test_negative_controls_catch_formula_defects(self) -> None:
        self.assertTrue(FORMULA_PATH.is_file(), f"missing formula at {FORMULA_PATH}")
        good = FORMULA_PATH.read_text(encoding="utf-8")
        self.assertEqual(validate_formula_text(good), [])

        # 1. Broken Ruby syntax
        bad_syntax = good + "\nclass Unclosed < Formula\n"
        probs = validate_formula_text(bad_syntax)
        if shutil.which("ruby"):
            self.assertTrue(any("syntax error" in p for p in probs), probs)

        # 2. Corrupted checksum (truncated)
        bad_sha = re.sub(r'sha256 "[0-9a-f]{64}"', 'sha256 "deadbeef"', good, count=1)
        probs = validate_formula_text(bad_sha, check_ruby=False)
        self.assertTrue(any("invalid sha256" in p for p in probs), probs)

        # 3. Missing `using: :nounzip` on raw binary download
        bad_nounzip = good.replace(",\n          using: :nounzip", "", 1)
        probs = validate_formula_text(bad_nounzip, check_ruby=False)
        self.assertTrue(any("using: :nounzip" in p for p in probs), probs)

        # 4. Insecure HTTP URL
        bad_http = good.replace("https://github.com/iskandarnorazli/Awanfs/releases/", "http://github.com/iskandarnorazli/Awanfs/releases/", 1)
        probs = validate_formula_text(bad_http, check_ruby=False)
        self.assertTrue(any("HTTPS" in p for p in probs), probs)

        # 5. Bad desc (trailing period)
        bad_desc = re.sub(r'(desc "[^"]+)"', r'\1."', good, count=1)
        probs = validate_formula_text(bad_desc, check_ruby=False)
        self.assertTrue(any("period" in p for p in probs), probs)

        # 6. Redundant explicit version
        bad_ver = good.replace('license "Apache-2.0"', 'version "0.3.0"\n  license "Apache-2.0"', 1)
        probs = validate_formula_text(bad_ver, check_ruby=False)
        self.assertTrue(any("redundant explicit `version`" in p for p in probs), probs)

        # 7. Missing service block
        bad_svc = re.sub(r"^\s*service\s+do\b.*?^\s*end\b", "", good, flags=re.MULTILINE | re.DOTALL)
        probs = validate_formula_text(bad_svc, check_ruby=False)
        self.assertTrue(any("service do" in p for p in probs), probs)

        # 8. Missing health check in test block
        bad_test = good.replace("/_awanfs/health/ready", "/wrong")
        probs = validate_formula_text(bad_test, check_ruby=False)
        self.assertTrue(any("/_awanfs/health/ready" in p for p in probs), probs)


if __name__ == "__main__":
    unittest.main()
