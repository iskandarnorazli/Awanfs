"""Run and validate fenced code examples across README.md and docs/*.md (#666).

Usage:
    python3 scripts/run_doc_examples.py --check-markers
    python3 scripts/run_doc_examples.py --binary server/target/release/awanfs --os linux
    python3 scripts/run_doc_examples.py --binary server/target/debug/awanfs.exe --os windows
"""

from __future__ import annotations

import argparse
import dataclasses
import io
import json
import os
import re
import shlex
import shutil
import socket
import ssl
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from typing import Dict, List, Optional, Sequence, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

RUNNABLE_LANGUAGES = frozenset({
    "sh",
    "bash",
    "powershell",
    "python",
    "js",
    "javascript",
    "ts",
    "typescript",
    "go",
    "rust",
})

VALID_NEEDS = frozenset({"none", "server", "tls", "sse", "repo"})
VALID_OS = frozenset({"linux", "windows", "any"})

DEFAULT_PLACEHOLDERS: Dict[str, str] = {
    "<bucket>": "doc-example-bkt",
    "<key>": "example.txt",
    "<access-key>": "s3admin",
    "<secret-key>": "s3secret",
    "<region>": "us-east-1",
}

FENCE_OPEN_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})(.*)$")

TRANSIENT_ENV_KEYS = frozenset({
    "_",
    "SHLVL",
    "PWD",
    "OLDPWD",
    "PIPESTATUS",
    "PS1",
    "PROMPT_COMMAND",
})


@dataclasses.dataclass(frozen=True)
class DocBlock:
    file: str
    start_line: int
    end_line: int
    language: str
    kind: str  # "run" | "norun" | "display"
    block_id: str
    reason: str
    needs: Tuple[str, ...]
    target_os: str
    timeout: int
    code: str
    info_raw: str


@dataclasses.dataclass
class BlockResult:
    block: DocBlock
    status: str  # "ok" | "FAIL" | "skip"
    detail: str = ""
    exit_code: int = 0


def _default_block_id(file_label: str, start_line: int) -> str:
    stem = os.path.splitext(os.path.basename(file_label))[0]
    return f"{stem}-L{start_line}"


def parse_info_string(
    info: str,
    file_label: str,
    start_line: int,
) -> Tuple[str, str, str, Tuple[str, ...], str, int]:
    """Parse a fenced block info string into (language, kind, block_id, needs, target_os, timeout)."""
    stripped = info.strip()
    if not stripped:
        raise ValueError(f"{file_label}:{start_line} unmarked fenced code block (empty info string)")

    parts = stripped.split(None, 1)
    language = parts[0].lower()
    rest = parts[1].strip() if len(parts) > 1 else ""
    default_id = _default_block_id(file_label, start_line)

    if language == "text" and not rest:
        return language, "display", default_id, (), "any", 120

    if rest.startswith("norun:") or rest == "norun":
        reason = rest[len("norun:") :].strip() if rest.startswith("norun:") else ""
        if not reason:
            raise ValueError(f"{file_label}:{start_line} norun marker requires a non-empty reason")
        return language, "norun", default_id, (), "any", 120

    if language == "text":
        raise ValueError(f"{file_label}:{start_line} unexpected marker on text block: {rest!r}")

    if not rest:
        raise ValueError(
            f"{file_label}:{start_line} unmarked {language!r} block; add 'run ...' or 'norun: <reason>'"
        )

    tokens = shlex.split(rest)
    if "norun:" in tokens or "norun" in tokens or any(t.startswith("norun:") for t in tokens):
        raise ValueError(f"{file_label}:{start_line} cannot combine 'run' and 'norun:' in {info!r}")

    if tokens[0] != "run":
        raise ValueError(
            f"{file_label}:{start_line} unmarked {language!r} block (expected 'run' or 'norun: <reason>', got {rest!r})"
        )

    if language not in RUNNABLE_LANGUAGES:
        raise ValueError(
            f"{file_label}:{start_line} language {language!r} cannot use 'run' (supported: {sorted(RUNNABLE_LANGUAGES)})"
        )

    block_id = default_id
    needs: Tuple[str, ...] = ("none",)
    target_os = "any"
    timeout = 120

    for tok in tokens[1:]:
        if "=" not in tok:
            raise ValueError(f"{file_label}:{start_line} unexpected bare token {tok!r} in info string")
        key, val = tok.split("=", 1)
        if key == "id":
            if not val:
                raise ValueError(f"{file_label}:{start_line} empty id=")
            block_id = val
        elif key == "needs":
            items = tuple(x.strip().lower() for x in val.split(",") if x.strip())
            if not items:
                raise ValueError(f"{file_label}:{start_line} empty needs=")
            for item in items:
                if item not in VALID_NEEDS:
                    raise ValueError(f"{file_label}:{start_line} unknown needs={item!r}")
            needs = items
        elif key == "os":
            val_l = val.lower()
            if val_l not in VALID_OS:
                raise ValueError(f"{file_label}:{start_line} invalid os={val!r}")
            target_os = val_l
        elif key == "timeout":
            try:
                timeout = int(val)
            except ValueError as exc:
                raise ValueError(f"{file_label}:{start_line} invalid timeout={val!r}") from exc
            if timeout <= 0:
                raise ValueError(f"{file_label}:{start_line} timeout must be positive, got {timeout}")
        else:
            raise ValueError(f"{file_label}:{start_line} unknown attribute {key!r}")

    return language, "run", block_id, needs, target_os, timeout


def extract_doc_blocks(markdown_text: str, file_label: str) -> List[DocBlock]:
    """Extract and validate every top-level fenced code block in markdown_text."""
    blocks: List[DocBlock] = []
    lines = markdown_text.splitlines()
    in_fence = False
    fence_char = ""
    fence_len = 0
    fence_indent = 0
    start_line = 0
    info_raw = ""
    body_lines: List[str] = []
    errors: List[str] = []

    for lineno, line in enumerate(lines, 1):
        if not in_fence:
            m = FENCE_OPEN_RE.match(line)
            if m:
                indent_str, fence, info_candidate = m.group(1), m.group(2), m.group(3).strip()
                fence_char = fence[0]
                fence_len = len(fence)
                fence_indent = len(indent_str)
                info_raw = info_candidate
                # CommonMark backtick info strings cannot contain backticks.
                if fence_char == "`" and "`" in info_raw:
                    continue
                in_fence = True
                start_line = lineno
                body_lines = []
        else:
            stripped = line.strip()
            if (
                len(stripped) >= fence_len
                and all(ch == fence_char for ch in stripped)
            ):
                try:
                    language, kind, block_id, needs, target_os, timeout = parse_info_string(
                        info_raw, file_label, start_line
                    )
                    reason = ""
                    if kind == "norun":
                        reason = info_raw.split(None, 1)[1][len("norun:") :].strip()
                    blocks.append(
                        DocBlock(
                            file=file_label,
                            start_line=start_line,
                            end_line=lineno,
                            language=language,
                            kind=kind,
                            block_id=block_id,
                            reason=reason,
                            needs=needs,
                            target_os=target_os,
                            timeout=timeout,
                            code="\n".join(body_lines),
                            info_raw=info_raw,
                        )
                    )
                except ValueError as exc:
                    errors.append(str(exc))
                in_fence = False
            else:
                if fence_indent and line.startswith(" " * fence_indent):
                    body_lines.append(line[fence_indent:])
                else:
                    body_lines.append(line)

    if in_fence:
        errors.append(f"{file_label}:{start_line} unclosed fenced code block")

    if errors:
        raise ValueError("\n".join(errors))

    return blocks


def iter_markdown_files(paths: Sequence[str], root: str = REPO_ROOT) -> List[Tuple[str, str]]:
    """Return sorted (abs_path, rel_label) pairs for Markdown files in paths."""
    found: List[Tuple[str, str]] = []
    seen = set()
    for p in paths:
        full = p if os.path.isabs(p) else os.path.join(root, p)
        if os.path.isdir(full):
            for dirpath, _, filenames in os.walk(full):
                for fname in sorted(filenames):
                    if fname.endswith(".md"):
                        ap = os.path.abspath(os.path.join(dirpath, fname))
                        if ap not in seen:
                            seen.add(ap)
                            rel = os.path.relpath(ap, root).replace("\\", "/")
                            found.append((ap, rel))
        elif os.path.isfile(full):
            ap = os.path.abspath(full)
            if ap not in seen:
                seen.add(ap)
                if os.path.isabs(p):
                    rel = os.path.basename(ap)
                else:
                    rel = os.path.relpath(ap, root).replace("\\", "/")
                found.append((ap, rel))
    return found


def collect_repo_blocks(
    paths: Sequence[str],
    root: str = REPO_ROOT,
) -> Tuple[List[DocBlock], List[str]]:
    """Parse all fenced code blocks across paths, collecting blocks and validation errors."""
    blocks: List[DocBlock] = []
    errors: List[str] = []
    for abs_path, rel_label in iter_markdown_files(paths, root=root):
        try:
            with open(abs_path, encoding="utf-8") as fh:
                text = fh.read()
            blocks.extend(extract_doc_blocks(text, rel_label))
        except ValueError as exc:
            errors.append(str(exc))
    return blocks, errors


def substitute_placeholders(
    code: str,
    *,
    port: int = 9000,
    scheme: str = "http",
    data_dir: str = "./s3-data",
    replacements: Optional[Dict[str, str]] = None,
) -> str:
    """Substitute documentation placeholders and non-default port into runnable code."""
    endpoint = f"{scheme}://127.0.0.1:{port}"
    table = dict(DEFAULT_PLACEHOLDERS)
    table["<endpoint>"] = endpoint
    table["<port>"] = str(port)
    table["<data-dir>"] = data_dir
    if replacements:
        table.update(replacements)

    out = code
    for k, v in table.items():
        out = out.replace(k, v)
    if port != 9000:
        out = out.replace("http://127.0.0.1:9000", f"{scheme}://127.0.0.1:{port}")
        out = out.replace("https://127.0.0.1:9000", f"{scheme}://127.0.0.1:{port}")
        out = out.replace("127.0.0.1:9000", f"127.0.0.1:{port}")
    return out


def format_block_line(block: DocBlock, status: str, detail: str = "") -> str:
    base = f"{block.file}:{block.start_line} {block.block_id}: {status}"
    if detail:
        if status == "skip":
            return f"{base} ({detail})"
        return f"{base} {detail}"
    return base


def _current_os() -> str:
    return "windows" if sys.platform == "win32" else "linux"


def _os_matches(block_os: str, target_os: str) -> bool:
    if target_os == "all":
        return True
    if block_os == "any":
        return True
    return block_os == target_os


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_for_port_free(host: str, port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.3):
                time.sleep(0.1)
        except OSError:
            return


def _wait_for_ready(url: str, proc: subprocess.Popen, timeout: float = 30.0) -> Optional[str]:
    deadline = time.monotonic() + timeout
    ctx = ssl._create_unverified_context() if url.startswith("https://") else None
    last_err = ""
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return f"server exited early with code {proc.returncode}"
        try:
            with urllib.request.urlopen(url, timeout=2.0, context=ctx) as resp:
                if 200 <= resp.status < 300:
                    return None
        except urllib.error.HTTPError as exc:
            last_err = f"HTTP {exc.code}"
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
        time.sleep(0.1)
    return last_err or f"timed out waiting for {url}"


_FAILURE_LINE_RE = re.compile(
    r"(?:\bFAILED\b|panicked at\b|assertion\b|\berror(?:\[E\d+\])?:|\bTraceback\b)",
    re.IGNORECASE,
)


def _tail_text(text: str, lines: int = 12) -> str:
    cleaned = [ln for ln in text.splitlines() if ln.strip()]
    if not cleaned:
        return ""
    matched = [ln for ln in cleaned if _FAILURE_LINE_RE.search(ln)]
    if matched:
        return " | ".join(matched[-lines:])
    return " | ".join(cleaned[-lines:])


def _tail_file(path: str, lines: int = 20) -> str:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return "".join(fh.readlines()[-lines:])
    except OSError:
        return ""


def _stop_process(proc: Optional[subprocess.Popen]) -> None:
    if proc is None or proc.poll() is not None:
        return
    if sys.platform == "win32":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
        except Exception:  # noqa: BLE001
            pass
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)


def _find_binary(explicit: Optional[str]) -> Optional[str]:
    exe = ".exe" if sys.platform == "win32" else ""
    candidates = [
        explicit,
        os.path.join(REPO_ROOT, "server", "target", "release", f"awanfs{exe}"),
        os.path.join(REPO_ROOT, "server", "target", "debug", f"awanfs{exe}"),
        shutil.which(f"awanfs{exe}"),
    ]
    for c in candidates:
        if c and os.path.isfile(c):
            return os.path.abspath(c)
    return None


def _clean_client_env(base: Dict[str, str]) -> Dict[str, str]:
    return {k: v for k, v in base.items() if not k.upper().startswith("AWS_")}


def _powershell_subprocess_env(ps_bin: str, env: Dict[str, str]) -> Dict[str, str]:
    out = dict(env)
    if os.path.basename(ps_bin).lower().startswith("powershell"):
        out.pop("PSModulePath", None)
    return out


def _seed_page_workdir(workdir: str) -> None:
    hello_path = os.path.join(workdir, "hello.txt")
    hello_bytes = b"hello awanfs" if sys.platform == "win32" else b"hello awanfs\n"
    with open(hello_path, "wb") as fh:
        fh.write(hello_bytes)

    tar_path = os.path.join(workdir, "dataset.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tf:
        payload = b"awanfs-doc-dataset\n"
        info = tarfile.TarInfo(name="README.txt")
        info.size = len(payload)
        tf.addfile(info, io.BytesIO(payload))


def _generate_self_signed_tls(tls_dir: str) -> Tuple[str, str]:
    openssl = shutil.which("openssl")
    if not openssl:
        raise RuntimeError("needs=tls requires openssl on PATH")
    cert_path = os.path.join(tls_dir, "cert.pem")
    key_path = os.path.join(tls_dir, "key.pem")
    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-keyout",
            key_path,
            "-out",
            cert_path,
            "-days",
            "1",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1,DNS:localhost",
        ],
        check=True,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
    )
    return cert_path, key_path


def _start_page_server(
    binary: str,
    page_tmp: str,
    needs_set: set,
    port: int,
) -> Tuple[subprocess.Popen, str, int, str]:
    actual_port = port if port != 0 else _pick_free_port()
    _wait_for_port_free("127.0.0.1", actual_port)

    data_dir = os.path.join(page_tmp, "s3-data")
    os.makedirs(data_dir, exist_ok=True)
    log_path = os.path.join(page_tmp, "server.log")

    srv_env = dict(os.environ)
    srv_env["AWANFS_ACCESS_KEY"] = "s3admin"
    srv_env["AWANFS_SECRET_KEY"] = "s3secret"
    srv_env.setdefault("AWANFS_LOG", "off")

    if binary.endswith(".py"):
        cmd = [sys.executable, binary]
    else:
        cmd = [binary]
    cmd.extend(["--port", str(actual_port), "--data-dir", data_dir])

    scheme = "http"
    if "sse" in needs_set:
        key_file = os.path.join(page_tmp, "master.key")
        with open(key_file, "w", encoding="utf-8") as fh:
            fh.write("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n")
        if sys.platform != "win32":
            os.chmod(key_file, 0o600)
        cmd.extend(["--sse-master-key-file", key_file])

    if "tls" in needs_set:
        cert_path, key_path = _generate_self_signed_tls(page_tmp)
        cmd.extend(["--cert", cert_path, "--key", key_path])
        scheme = "https"

    log_fh = open(log_path, "ab")
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            env=srv_env,
            cwd=page_tmp,
        )
    finally:
        log_fh.close()

    ready_err = _wait_for_ready(f"{scheme}://127.0.0.1:{actual_port}/_awanfs/health/ready", proc)
    if ready_err:
        _stop_process(proc)
        raise RuntimeError(f"server failed to become ready: {ready_err}; log: {_tail_file(log_path)}")

    return proc, scheme, actual_port, data_dir


def _run_subprocess(
    argv: Sequence[str],
    *,
    cwd: str,
    env: Dict[str, str],
    timeout: int,
) -> Tuple[int, str]:
    try:
        proc = subprocess.run(
            list(argv),
            cwd=cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        output = (proc.stderr or "") + ("\n" + proc.stdout if proc.returncode != 0 and proc.stdout else "")
        return proc.returncode, output
    except subprocess.TimeoutExpired as exc:
        err = (exc.stderr or b"").decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        return 124, f"timeout after {timeout}s\n{err}"


def _merge_captured_env(page_env: Dict[str, str], env_json_path: str) -> None:
    if not os.path.isfile(env_json_path):
        return
    try:
        with open(env_json_path, encoding="utf-8-sig") as fh:
            captured = json.load(fh)
    except Exception:  # noqa: BLE001
        return
    if not isinstance(captured, dict):
        return
    for k, v in captured.items():
        if k not in TRANSIENT_ENV_KEYS and isinstance(v, str):
            page_env[k] = v


def _execute_block(
    block: DocBlock,
    code: str,
    *,
    page_workdir: str,
    page_tmp: str,
    page_env: Dict[str, str],
) -> Tuple[int, str]:
    cwd = REPO_ROOT if "repo" in block.needs else page_workdir
    lang = block.language

    if lang == "python":
        script_path = os.path.join(page_tmp, f"block_{block.start_line}.py")
        with open(script_path, "w", encoding="utf-8") as fh:
            fh.write(code + "\n")
        return _run_subprocess([sys.executable, script_path], cwd=cwd, env=page_env, timeout=block.timeout)

    if lang in ("bash", "sh"):
        shell = shutil.which("bash") if lang == "bash" else (shutil.which("sh") or shutil.which("bash"))
        if not shell:
            return 127, f"{lang} executable not found on PATH"
        env_json = os.path.join(page_tmp, f"env_{block.start_line}.json")
        if os.path.exists(env_json):
            os.remove(env_json)
        py_exe = sys.executable.replace("\\", "/")
        env_json_posix = env_json.replace("\\", "/")
        script_path = os.path.join(page_tmp, f"block_{block.start_line}.sh")
        wrapper = (
            "set -euo pipefail\n"
            f"{code}\n"
            f'"{py_exe}" -c "import json, os; open({env_json_posix!r}, \'w\', encoding=\'utf-8\').write(json.dumps(dict(os.environ)))"\n'
        )
        with open(script_path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(wrapper)
        rc, out = _run_subprocess([shell, script_path], cwd=cwd, env=page_env, timeout=block.timeout)
        if rc == 0:
            _merge_captured_env(page_env, env_json)
        return rc, out

    if lang == "powershell":
        ps_bin = shutil.which("pwsh") or shutil.which("powershell")
        if not ps_bin:
            return 127, "pwsh/powershell executable not found on PATH"
        env_json = os.path.join(page_tmp, f"env_{block.start_line}.json")
        if os.path.exists(env_json):
            os.remove(env_json)
        ps_lines = ["$ErrorActionPreference = 'Stop'"]
        for raw_line in code.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            ps_lines.append("$global:LASTEXITCODE = 0")
            ps_lines.append(line)
            ps_lines.append("if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }")
        ps_lines.append(
            "$envMap = @{}; Get-ChildItem Env: | ForEach-Object { $envMap[$_.Name] = $_.Value }; "
            f"$envMap | ConvertTo-Json -Compress | Set-Content -Encoding UTF8 -Path '{env_json}'"
        )
        ps_path = os.path.join(page_tmp, f"block_{block.start_line}.ps1")
        with open(ps_path, "w", encoding="utf-8") as fh:
            fh.write("\n".join(ps_lines) + "\n")
        ps_env = _powershell_subprocess_env(ps_bin, page_env)
        rc, out = _run_subprocess(
            [ps_bin, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ps_path],
            cwd=cwd,
            env=ps_env,
            timeout=block.timeout,
        )
        if rc == 0:
            _merge_captured_env(page_env, env_json)
        return rc, out

    if lang in ("js", "javascript", "ts", "typescript"):
        node_bin = shutil.which("node")
        if not node_bin:
            return 127, "node executable not found on PATH"
        js_sdk_dir = os.path.join(REPO_ROOT, "tests", "clients", "js-sdk")
        mjs_path = os.path.join(js_sdk_dir, f".doc_example_{os.getpid()}_{block.start_line}.mjs")
        with open(mjs_path, "w", encoding="utf-8") as fh:
            fh.write(code + "\n")
        try:
            return _run_subprocess([node_bin, mjs_path], cwd=cwd, env=page_env, timeout=block.timeout)
        finally:
            try:
                os.remove(mjs_path)
            except OSError:
                pass

    if lang == "go":
        go_bin = shutil.which("go")
        if not go_bin:
            return 127, "go executable not found on PATH"
        go_sdk_dir = os.path.join(REPO_ROOT, "tests", "clients", "go-sdk")
        go_work = os.path.join(page_tmp, f"go_{block.start_line}")
        os.makedirs(go_work, exist_ok=True)
        for fname in ("go.mod", "go.sum"):
            src = os.path.join(go_sdk_dir, fname)
            if os.path.isfile(src):
                shutil.copy2(src, os.path.join(go_work, fname))
        with open(os.path.join(go_work, "main.go"), "w", encoding="utf-8") as fh:
            fh.write(code + "\n")
        if not os.path.isfile(os.path.join(go_work, "go.sum")):
            tidy_rc, tidy_out = _run_subprocess([go_bin, "mod", "tidy"], cwd=go_work, env=page_env, timeout=block.timeout)
            if tidy_rc != 0:
                return tidy_rc, tidy_out
        return _run_subprocess([go_bin, "run", "."], cwd=go_work, env=page_env, timeout=block.timeout)

    if lang == "rust":
        cargo_bin = shutil.which("cargo")
        if not cargo_bin:
            return 127, "cargo executable not found on PATH"
        rust_sdk_dir = os.path.join(REPO_ROOT, "tests", "clients", "rust-sdk")
        rust_work = os.path.join(page_tmp, f"rust_{block.start_line}")
        os.makedirs(os.path.join(rust_work, "src"), exist_ok=True)
        shutil.copy2(os.path.join(rust_sdk_dir, "Cargo.toml"), os.path.join(rust_work, "Cargo.toml"))
        lock_src = os.path.join(rust_sdk_dir, "Cargo.lock")
        if os.path.isfile(lock_src):
            shutil.copy2(lock_src, os.path.join(rust_work, "Cargo.lock"))
        with open(os.path.join(rust_work, "src", "main.rs"), "w", encoding="utf-8") as fh:
            fh.write(code + "\n")
        rust_env = dict(page_env)
        rust_env.setdefault("CARGO_TARGET_DIR", os.path.join(rust_sdk_dir, "target"))
        return _run_subprocess(
            [cargo_bin, "run", "--locked", "--quiet"],
            cwd=rust_work,
            env=rust_env,
            timeout=max(block.timeout, 180),
        )

    return 2, f"unsupported runnable language {lang!r}"


def _print_counts_and_norun(blocks: Sequence[DocBlock], results: Optional[Sequence[BlockResult]] = None) -> None:
    runnable_total = sum(1 for b in blocks if b.kind == "run")
    display_total = sum(1 for b in blocks if b.kind == "display")
    norun_blocks = [b for b in blocks if b.kind == "norun"]
    if results is None:
        print(f"markers: OK (total={len(blocks)} runnable={runnable_total} display={display_total} norun={len(norun_blocks)})")
    else:
        passed = sum(1 for r in results if r.status == "ok")
        failed = sum(1 for r in results if r.status == "FAIL")
        skipped = sum(1 for r in results if r.status == "skip")
        print(
            f"summary: total={len(blocks)} runnable={runnable_total} display={display_total} "
            f"norun={len(norun_blocks)} passed={passed} failed={failed} skipped={skipped}"
        )
    if norun_blocks:
        print("norun blocks:")
        for b in norun_blocks:
            print(f"  {b.file}:{b.start_line}: {b.reason}")


def check_markers(paths: Sequence[str], root: str = REPO_ROOT) -> int:
    blocks, errors = collect_repo_blocks(paths, root=root)
    for err in errors:
        print(f"ERROR: {err}")
    if errors:
        return 1
    _print_counts_and_norun(blocks)
    return 0


def run_pages(
    paths: Sequence[str],
    *,
    root: str = REPO_ROOT,
    binary: Optional[str] = None,
    build: bool = False,
    target_os: str = "auto",
    port: int = 9000,
    default_timeout: Optional[int] = None,
) -> int:
    resolved_os = _current_os() if target_os == "auto" else target_os
    blocks, errors = collect_repo_blocks(paths, root=root)
    for err in errors:
        print(f"ERROR: {err}")
    if errors:
        return 1

    # Group blocks by file while preserving page order.
    pages: Dict[str, List[DocBlock]] = {}
    for b in blocks:
        pages.setdefault(b.file, []).append(b)

    # Determine if any runnable block on the selected OS requires starting a server.
    any_server_needed = any(
        b.kind == "run"
        and _os_matches(b.target_os, resolved_os)
        and any(n in ("server", "tls", "sse") for n in b.needs)
        for b in blocks
    )

    bin_path: Optional[str] = None
    if any_server_needed:
        if build and not binary:
            res = subprocess.run(
                ["cargo", "build", "--locked", "--release", "--bin", "awanfs", "--manifest-path", os.path.join(REPO_ROOT, "server", "Cargo.toml")],
                cwd=REPO_ROOT,
            )
            if res.returncode != 0:
                print("ERROR: cargo build failed")
                return 1
        bin_path = _find_binary(binary)
        if not bin_path:
            print("ERROR: awanfs binary not found (pass --binary <path> or --build)")
            return 1

    all_results: List[BlockResult] = []
    any_failed = False

    for page_file, page_blocks in pages.items():
        active_runnables = [
            b for b in page_blocks if b.kind == "run" and _os_matches(b.target_os, resolved_os)
        ]
        page_needs = {n for b in active_runnables for n in b.needs}
        needs_server = bool(page_needs & {"server", "tls", "sse"})

        page_tmp = tempfile.mkdtemp(prefix="awanfs_doc_page_")
        page_workdir = os.path.join(page_tmp, "work")
        os.makedirs(page_workdir, exist_ok=True)
        _seed_page_workdir(page_workdir)
        page_env = _clean_client_env(dict(os.environ))

        proc: Optional[subprocess.Popen] = None
        scheme = "http"
        actual_port = port if port != 0 else 9000
        data_dir = os.path.join(page_tmp, "s3-data")

        try:
            if needs_server:
                assert bin_path is not None
                proc, scheme, actual_port, data_dir = _start_page_server(
                    bin_path, page_tmp, page_needs, port
                )

            for b in page_blocks:
                if b.kind == "display":
                    res = BlockResult(b, "skip", "display-only")
                    all_results.append(res)
                    continue
                if b.kind == "norun":
                    res = BlockResult(b, "skip", b.reason)
                    all_results.append(res)
                    print(format_block_line(b, "skip", b.reason))
                    continue
                if not _os_matches(b.target_os, resolved_os):
                    reason = f"os={b.target_os} skipped on {resolved_os}"
                    res = BlockResult(b, "skip", reason)
                    all_results.append(res)
                    print(format_block_line(b, "skip", reason))
                    continue

                effective_block = (
                    dataclasses.replace(b, timeout=default_timeout)
                    if default_timeout is not None
                    else b
                )
                rendered_code = substitute_placeholders(
                    effective_block.code,
                    port=actual_port,
                    scheme=scheme,
                    data_dir=data_dir,
                )
                rc, output = _execute_block(
                    effective_block,
                    rendered_code,
                    page_workdir=page_workdir,
                    page_tmp=page_tmp,
                    page_env=page_env,
                )
                if rc == 0:
                    res = BlockResult(b, "ok")
                    all_results.append(res)
                    print(format_block_line(b, "ok"))
                else:
                    any_failed = True
                    tail = _tail_text(output) or f"exit code {rc}"
                    res = BlockResult(b, "FAIL", tail, exit_code=rc)
                    all_results.append(res)
                    print(format_block_line(b, "FAIL", tail))
        except Exception as exc:  # noqa: BLE001
            any_failed = True
            print(f"{page_file}:0 server: FAIL {exc}")
        finally:
            _stop_process(proc)
            if needs_server:
                _wait_for_port_free("127.0.0.1", actual_port, timeout=10.0)
            shutil.rmtree(page_tmp, ignore_errors=True)

    _print_counts_and_norun(blocks, all_results)
    return 1 if any_failed else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("paths", nargs="*", default=["README.md", "docs"], help="Markdown files or directories to check")
    ap.add_argument("--check-markers", action="store_true", help="Only validate fence info-string markers without executing")
    ap.add_argument("--os", dest="target_os", choices=["auto", "linux", "windows", "all"], default="auto", help="Which os= blocks to run")
    ap.add_argument("--binary", help="Path to awanfs server binary")
    ap.add_argument("--build", action="store_true", help="Build release awanfs binary before running")
    ap.add_argument("--port", type=int, default=9000, help="Port for per-page AwanFS server (0 for ephemeral)")
    ap.add_argument("--timeout", type=int, default=None, help="Override per-block timeout in seconds")
    args = ap.parse_args(argv)

    if args.check_markers:
        return check_markers(args.paths)

    return run_pages(
        args.paths,
        binary=args.binary,
        build=args.build,
        target_os=args.target_os,
        port=args.port,
        default_timeout=args.timeout,
    )


if __name__ == "__main__":
    sys.exit(main())
