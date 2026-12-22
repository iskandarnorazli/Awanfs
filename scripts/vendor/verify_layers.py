#!/usr/bin/env python3
"""Declarative architectural import-layer & global boundary linter (stdlib-only).

Enforces directed import rules, top-level directory allowlists, external package
fences, lazy-import guards, and forbidden DOM/Canvas globals across Python,
TypeScript/JavaScript, Rust, and Dart repositories.

Modes:
  verify_layers.py --root <dir> --preset coop-seam [--json]
  verify_layers.py --root <dir> --config <layers.json> [--json]

Error codes:
  COOP-E-LAYER-MANIFEST  - malformed config, duplicate JSON keys, or unknown layer ref.
  COOP-E-LAYER-PARSE     - unreadable or syntactically invalid source file in a fenced layer.
  COOP-E-TOP-LEVEL-DIR   - unexpected top-level directory outside allowed_top_level_dirs.
  COOP-E-LAYER-BOUNDARY  - forbidden cross-layer or external package import.
  COOP-E-FORBIDDEN-GLOBAL - forbidden runtime/DOM/Canvas global referenced in a fenced layer.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import posixpath
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_IGNORE_DIRS = frozenset({
    ".git",
    ".hg",
    ".svn",
    "node_modules",
    "target",
    "__pycache__",
    ".venv",
    "venv",
    ".mypy_cache",
    ".pytest_cache",
    ".dart_tool",
    "dist",
    "build",
})

SOURCE_EXTS = frozenset({
    ".py",
    ".ts",
    ".tsx",
    ".js",
    ".jsx",
    ".mjs",
    ".cjs",
    ".rs",
    ".dart",
})

COOP_SEAM_PRESET: dict[str, Any] = {
    "layers": {
        "logic_fence": {
            "globs": ["src/sim/**", "src/net/**", "src/input/**", "src/state/**"],
            "forbidden_imports": ["presentation_fence"],
            "forbidden_globals": [
                "window",
                "document",
                "localStorage",
                "sessionStorage",
                "HTMLCanvasElement",
                "CanvasRenderingContext2D",
                "WebGLRenderingContext",
                "WebGL2RenderingContext",
                "AudioContext",
                "webkitAudioContext",
                "requestAnimationFrame",
            ],
        },
        "presentation_fence": {
            "globs": ["src/render/**", "src/audio/**", "src/story/**", "src/ui/**"],
        },
        "render_audio_fence": {
            "globs": ["src/render/**", "src/audio/**"],
            "forbidden_imports": ["net_transport"],
        },
        "net_transport": {
            "globs": ["src/net/**"],
        },
    }
}


@dataclass(frozen=True)
class LayerViolation:
    code: str
    rule: str
    file: str
    line: int
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "rule": self.rule,
            "file": self.file,
            "line": self.line,
            "message": self.message,
        }


@dataclass(frozen=True)
class ExtractedImport:
    raw: str
    line: int
    resolved_paths: tuple[str, ...]  # candidate repo-relative POSIX paths
    external_pkg: str | None
    lazy: bool = False


# ---------------------------------------------------------------------------
# Deterministic POSIX glob compiler
# ---------------------------------------------------------------------------

def _compile_glob(pattern: str) -> re.Pattern[str]:
    pat = pattern.replace("\\", "/")
    while pat.startswith("./"):
        pat = pat[2:]
    pat = pat.lstrip("/")
    i = 0
    n = len(pat)
    parts: list[str] = ["^"]
    while i < n:
        if pat[i : i + 3] == "**/":
            parts.append("(?:.+/)?")
            i += 3
        elif pat[i : i + 3] == "/**" and i + 3 == n:
            parts.append("(?:/.*)")
            i += 3
        elif pat[i : i + 2] == "**":
            parts.append(".*")
            i += 2
        elif pat[i] == "*":
            parts.append("[^/]*")
            i += 1
        elif pat[i] == "?":
            parts.append("[^/]")
            i += 1
        else:
            parts.append(re.escape(pat[i]))
            i += 1
    parts.append("$")
    return re.compile("".join(parts))


def _load_json_no_dupes(path: Path) -> tuple[Any, list[str]]:
    dupes: list[str] = []

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in items:
            if k in out:
                dupes.append(k)
            out[k] = v
        return out

    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=pairs), dupes


# ---------------------------------------------------------------------------
# Comment/string stripping & tokenizing helpers
# ---------------------------------------------------------------------------

_RUST_RAW_STR_RE = re.compile(r'(?:br|cr|r)(#*)"')
_RUST_BCHAR_RE = re.compile(r"b'(?:\\(?:x[0-9a-fA-F]{2}|.)|[^'\\])'")
_RUST_CHAR_RE = re.compile(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\])'")


def _strip_rust_comments_and_strings(source: str) -> str:
    """Strip Rust // and nested /* */ comments and blank string interiors, preserving line counts."""
    out: list[str] = []
    n = len(source)
    i = 0
    while i < n:
        ch = source[i]
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            out.append("  ")
            i += 2
            while i < n and source[i] != "\n":
                out.append(" ")
                i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            depth = 1
            out.append("  ")
            i += 2
            while i < n and depth > 0:
                if source[i] == "/" and i + 1 < n and source[i + 1] == "*":
                    depth += 1
                    out.append("  ")
                    i += 2
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    depth -= 1
                    out.append("  ")
                    i += 2
                else:
                    out.append("\n" if source[i] == "\n" else " ")
                    i += 1
            continue
        if ch in ("r", "b", "c"):
            m_raw = _RUST_RAW_STR_RE.match(source, i)
            if m_raw:
                closer = '"' + m_raw.group(1)
                start = i
                i = m_raw.end()
                pos = source.find(closer, i)
                end = n if pos == -1 else pos + len(closer)
                out.append('""' + "\n" * source[start:end].count("\n"))
                i = end
                continue
        # Skip Rust byte char literal b'"' / b'\x22' or char literal '"' so '"' does not open a string
        if ch == "b" and i + 1 < n and source[i + 1] == "'":
            m_bch = _RUST_BCHAR_RE.match(source, i)
            if m_bch:
                out.append(" " * (m_bch.end() - i))
                i = m_bch.end()
                continue
        if ch == "'":
            m_ch = _RUST_CHAR_RE.match(source, i)
            if m_ch:
                out.append(" " * (m_ch.end() - i))
                i = m_ch.end()
                continue
        if ch == '"':
            start = i
            i += 1
            while i < n and source[i] != '"':
                if source[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                i += 1
            if i < n:
                i += 1
            out.append('""' + "\n" * source[start:i].count("\n"))
            continue
        out.append(ch)
        i += 1
    return "".join(out)


# ---------------------------------------------------------------------------
# Language-specific import & global extractors
# ---------------------------------------------------------------------------

def _is_type_checking_guard(test: ast.expr) -> bool:
    if isinstance(test, ast.Name) and test.id == "TYPE_CHECKING":
        return True
    if isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING":
        return True
    return False


def _catches_import_error(handlers: list[ast.ExceptHandler]) -> bool:
    for h in handlers:
        if h.type is None:
            return True
        names: list[str] = []
        if isinstance(h.type, ast.Name):
            names.append(h.type.id)
        elif isinstance(h.type, ast.Tuple):
            for elt in h.type.elts:
                if isinstance(elt, ast.Name):
                    names.append(elt.id)
        if any(nm in ("ImportError", "ModuleNotFoundError", "Exception") for nm in names):
            return True
    return False


def _extract_python(
    rel_posix: str,
    source: str,
    known_files: set[str],
) -> tuple[list[ExtractedImport], list[tuple[str, int]], str | None]:
    try:
        tree = ast.parse(source.lstrip("\ufeff"), filename=rel_posix)
    except SyntaxError as exc:
        return [], [], f"Python syntax error at line {exc.lineno or 0}: {exc.msg}"

    imports: list[ExtractedImport] = []
    cur_dir = posixpath.dirname(rel_posix)

    def _module_to_candidates(mod_path: str) -> tuple[str, ...]:
        slash = mod_path.replace(".", "/").strip("/")
        if not slash:
            return ()
        cands = [f"{slash}.py", f"{slash}/__init__.py", slash]
        matched = [c for c in cands if c in known_files]
        return tuple(matched) if matched else tuple(cands)

    try_nodes = (ast.Try, ast.TryStar) if hasattr(ast, "TryStar") else (ast.Try,)
    match_cls = getattr(ast, "Match", None)

    def _visit_stmts(stmts: list[ast.stmt], lazy: bool) -> None:
        for node in stmts:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    pkg = alias.name.split(".", 1)[0]
                    cands = _module_to_candidates(alias.name)
                    imports.append(ExtractedImport(alias.name, node.lineno, cands, pkg, lazy=lazy))
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    base = cur_dir
                    for _ in range(node.level - 1):
                        base = posixpath.dirname(base)
                    mod_tail = (node.module or "").replace(".", "/")
                    joined = posixpath.normpath(posixpath.join(base, mod_tail)) if mod_tail else base
                    joined = "" if joined == "." else joined
                    cands: list[str] = []
                    if joined:
                        cands.extend([f"{joined}.py", f"{joined}/__init__.py", joined])
                    for alias in node.names:
                        if alias.name != "*":
                            sub = posixpath.join(joined, alias.name) if joined else alias.name
                            cands.extend([f"{sub}.py", f"{sub}/__init__.py", sub])
                    raw = "." * node.level + (node.module or "")
                    imports.append(ExtractedImport(raw, node.lineno, tuple(dict.fromkeys(cands)), None, lazy=lazy))
                elif node.module:
                    pkg = node.module.split(".", 1)[0]
                    cands = list(_module_to_candidates(node.module))
                    for alias in node.names:
                        if alias.name != "*":
                            cands.extend(_module_to_candidates(f"{node.module}.{alias.name}"))
                    imports.append(ExtractedImport(node.module, node.lineno, tuple(dict.fromkeys(cands)), pkg, lazy=lazy))
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                _visit_stmts(node.body, True)
            elif isinstance(node, ast.ClassDef):
                _visit_stmts(node.body, lazy)
            elif isinstance(node, ast.If):
                body_lazy = lazy or _is_type_checking_guard(node.test)
                _visit_stmts(node.body, body_lazy)
                _visit_stmts(node.orelse, lazy)
            elif isinstance(node, try_nodes):
                try_lazy = lazy or _catches_import_error(node.handlers)
                _visit_stmts(node.body, try_lazy)
                for h in node.handlers:
                    _visit_stmts(h.body, lazy)
                _visit_stmts(node.orelse, lazy)
                _visit_stmts(node.finalbody, lazy)
            elif match_cls is not None and isinstance(node, match_cls):
                for case in node.cases:
                    _visit_stmts(case.body, lazy)
            elif isinstance(node, (ast.With, ast.AsyncWith, ast.For, ast.AsyncFor, ast.While)):
                _visit_stmts(node.body, lazy)
                if hasattr(node, "orelse"):
                    _visit_stmts(node.orelse, lazy)

    _visit_stmts(tree.body, False)

    globals_found: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Load, ast.Store)):
            globals_found.append((node.id, getattr(node, "lineno", 1)))
    return imports, globals_found, None


def _ts_resolve_specifier(rel_posix: str, spec: str, known_files: set[str]) -> tuple[tuple[str, ...], str | None]:
    if spec.startswith("."):
        cur_dir = posixpath.dirname(rel_posix)
        joined = posixpath.normpath(posixpath.join(cur_dir, spec))
        if joined.startswith("../") or joined == "..":
            return (joined,), None
        base_no_ext = joined
        for js_ext, ts_alts in ((".js", (".ts", ".tsx", ".js")), (".mjs", (".mts", ".ts", ".mjs")), (".cjs", (".cts", ".ts", ".cjs"))):
            if joined.endswith(js_ext):
                stem = joined[: -len(js_ext)]
                cands = [stem + alt for alt in ts_alts] + [joined]
                matched = [c for c in cands if c in known_files]
                return (tuple(matched) if matched else tuple(dict.fromkeys(cands))), None
        cands = [
            base_no_ext,
            f"{base_no_ext}.ts",
            f"{base_no_ext}.tsx",
            f"{base_no_ext}.js",
            f"{base_no_ext}.jsx",
            f"{base_no_ext}.mjs",
            f"{base_no_ext}/index.ts",
            f"{base_no_ext}/index.tsx",
            f"{base_no_ext}/index.js",
        ]
        matched = [c for c in cands if c in known_files]
        return (tuple(matched) if matched else tuple(dict.fromkeys(cands))), None

    # Bare package specifier (e.g. 'react', '@pixi/core/foo')
    parts = spec.split("/")
    pkg = "/".join(parts[:2]) if spec.startswith("@") and len(parts) >= 2 else parts[0]
    return (), pkg


_HEX_CHARS = frozenset("0123456789abcdefABCDEF")
_JS_SIMPLE_ESCAPES = {
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "b": "\b",
    "f": "\f",
    "v": "\v",
}


def _decode_js_escape(source: str, pos: int, line: int) -> tuple[str, int, int]:
    """Decode one JS/TS string or template escape starting at source[pos] == '\\\\'."""
    n = len(source)
    nxt = source[pos + 1]
    if nxt == "\n":
        return "", pos + 2, line + 1
    if nxt == "\r":
        if pos + 2 < n and source[pos + 2] == "\n":
            return "", pos + 3, line + 1
        return "", pos + 2, line + 1
    if nxt == "x" and pos + 3 < n:
        h = source[pos + 2 : pos + 4]
        if all(c in _HEX_CHARS for c in h):
            return chr(int(h, 16)), pos + 4, line
    if nxt == "u":
        if pos + 2 < n and source[pos + 2] == "{":
            end_b = source.find("}", pos + 3)
            if end_b > pos + 3:
                h = source[pos + 3 : end_b]
                if all(c in _HEX_CHARS for c in h):
                    cp = int(h, 16)
                    if 0 <= cp <= 0x10FFFF:
                        return chr(cp), end_b + 1, line
        elif pos + 5 < n:
            h = source[pos + 2 : pos + 6]
            if all(c in _HEX_CHARS for c in h):
                return chr(int(h, 16)), pos + 6, line
    if nxt in _JS_SIMPLE_ESCAPES:
        return _JS_SIMPLE_ESCAPES[nxt], pos + 2, line
    if nxt == "0" and not (pos + 2 < n and source[pos + 2].isdigit()):
        return "\0", pos + 2, line
    return nxt, pos + 2, line


def _ts_tokenize_with_strings(source: str) -> list[tuple[str, str, int]]:
    """Tokenize TS/JS skipping comments/regexes while preserving decoded string/template literal contents."""
    tokens: list[tuple[str, str, int]] = []  # (kind, text, line)
    n = len(source)
    i = 0
    line = 1
    brace_depth = 0
    tpl_stack: list[int] = []
    regex_prev = {
        "", "(", "[", "{", ",", ":", ";", "!", "?", "=", "=>", "&&", "||", "??",
        "+", "-", "*", "%", "&", "|", "^", "~", "<", ">", "==", "===", "!=", "!==",
        "return", "case", "throw", "typeof", "void", "await", "yield", "in", "of", "delete", "else",
    }

    def _scan_tpl(k: int, ln: int) -> tuple[int, int, bool, str]:
        buf: list[str] = []
        while k < n:
            c = source[k]
            if c == "\\" and k + 1 < n:
                ch_dec, k, ln = _decode_js_escape(source, k, ln)
                if ch_dec:
                    buf.append(ch_dec)
                continue
            if c == "`":
                return k + 1, ln, False, "".join(buf)
            if c == "$" and k + 1 < n and source[k + 1] == "{":
                return k + 2, ln, True, "".join(buf)
            if c == "\n":
                ln += 1
            buf.append(c)
            k += 1
        return n, ln, False, "".join(buf)

    while i < n:
        ch = source[i]
        if ch in " \t\r":
            i += 1
            continue
        if ch == "\n":
            line += 1
            i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            i += 2
            while i < n:
                if source[i] == "\n":
                    line += 1
                    i += 1
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    i += 2
                    break
                else:
                    i += 1
            continue
        if ch == "/" and (not tokens or (tokens[-1][0] in ("PUNCT", "IDENT") and tokens[-1][1] in regex_prev)):
            i += 1
            in_cls = False
            while i < n and source[i] != "\n":
                c = source[i]
                if c == "\\" and i + 1 < n:
                    i += 2
                    continue
                if c == "[":
                    in_cls = True
                elif c == "]":
                    in_cls = False
                elif c == "/" and not in_cls:
                    i += 1
                    while i < n and source[i].isalpha():
                        i += 1
                    break
                i += 1
            tokens.append(("REGEX", "/re/", line))
            continue
        if ch in ("'", '"'):
            q = ch
            start_ln = line
            i += 1
            buf: list[str] = []
            while i < n and source[i] != q:
                if source[i] == "\\" and i + 1 < n:
                    ch_dec, i, line = _decode_js_escape(source, i, line)
                    if ch_dec:
                        buf.append(ch_dec)
                    continue
                if source[i] == "\n":
                    line += 1
                buf.append(source[i])
                i += 1
            if i < n:
                i += 1
            tokens.append(("STR", "".join(buf), start_ln))
            continue
        if ch == "`":
            start_ln = line
            i, line, entered, content = _scan_tpl(i + 1, line)
            if entered:
                tokens.append(("TPL_HEAD", content, start_ln))
                brace_depth += 1
                tpl_stack.append(brace_depth)
                tokens.append(("PUNCT", "${", line))
            else:
                tokens.append(("TPL_PLAIN", content, start_ln))
            continue
        if ch == "{":
            brace_depth += 1
            tokens.append(("PUNCT", "{", line))
            i += 1
            continue
        if ch == "}":
            if tpl_stack and brace_depth == tpl_stack[-1]:
                tpl_stack.pop()
                brace_depth -= 1
                tokens.append(("PUNCT", "}", line))
                seg_ln = line
                i, line, entered, content = _scan_tpl(i + 1, line)
                if entered:
                    tokens.append(("TPL_MID", content, seg_ln))
                    brace_depth += 1
                    tpl_stack.append(brace_depth)
                    tokens.append(("PUNCT", "${", line))
                else:
                    tokens.append(("TPL_TAIL", content, seg_ln))
                continue
            brace_depth = max(0, brace_depth - 1)
            tokens.append(("PUNCT", "}", line))
            i += 1
            continue
        if ch.isalpha() or ch in "_$":
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_$"):
                i += 1
            tokens.append(("IDENT", source[start:i], line))
            continue
        if ch.isdigit():
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_."):
                i += 1
            tokens.append(("NUM", "0", line))
            continue
        if i + 2 < n and source[i : i + 3] in ("===", "!==", "..."):
            tokens.append(("PUNCT", source[i : i + 3], line))
            i += 3
            continue
        if i + 1 < n and source[i : i + 2] in ("++", "--", "?.", "=>", "&&", "||", "??", "==", "!=", "<=", ">=", "**"):
            tokens.append(("PUNCT", source[i : i + 2], line))
            i += 2
            continue
        tokens.append(("PUNCT", ch, line))
        i += 1
    return tokens


_TS_STMT_STOP_KWS = frozenset({
    "import", "export", "function", "class", "const", "let", "var",
    "interface", "enum", "return", "if", "for", "while", "switch", "throw",
})
_TS_EXPR_PREV = frozenset({
    "?", ":", "+", "-", "*", "/", "%", "**", "&&", "||", "??", "|", "&", "^",
    "=", "==", "===", "!=", "!==", "<", "<=", ">=", "!", "~", "(", "[", "=>",
    "return", "throw", "case", "typeof", "await", "yield", "new", "delete",
    "in", "instanceof",
})
_TS_GROUP_PAREN_PREV = frozenset({
    ";", "{", "}", "(", "[", ",", ":", "?", "=", "=>", "...",
    "&&", "||", "??", "|", "&", "^", "+", "-", "*", "/", "%", "**", "!", "~",
    "==", "===", "!=", "!==", "<", "<=", ">=",
    "return", "throw", "await", "yield", "typeof", "void",
    "case", "in", "of", "delete", "new", "else", "instanceof",
})
_TS_NON_GENERIC_PREV_KWS = frozenset({
    "return", "throw", "case", "typeof", "void", "await", "yield", "delete",
    "in", "of", "instanceof", "else", "if", "while", "for", "switch", "as", "satisfies",
})
_TS_GENERIC_FORBIDDEN_TOKS = frozenset({
    ";", "&&", "||", "??", "=", "==", "===", "!=", "!==", "<=", ">=",
    "+", "-", "*", "/", "%", "**", "!", "~",
    "return", "if", "while", "for", "throw", "case", "else", "switch",
    "const", "let", "var", "function", "class", "import", "export",
})


def _find_matching_forward(tokens: list[tuple[str, str, int]], open_idx: int, open_ch: str, close_ch: str, limit: int = 256) -> int:
    """Return index of matching close_ch for tokens[open_idx], or -1 if unmatched within limit."""
    n = len(tokens)
    end_bound = min(n, open_idx + limit)
    depth = 0
    for k in range(open_idx, end_bound):
        t = tokens[k][1]
        if t == open_ch or (open_ch == "{" and t == "${"):
            depth += 1
        elif t == close_ch:
            depth -= 1
            if depth == 0:
                return k
    return -1


def _find_matching_backward(tokens: list[tuple[str, str, int]], close_idx: int, min_idx: int, open_ch: str, close_ch: str) -> int:
    """Return index of matching open_ch for tokens[close_idx], or -1 if unmatched."""
    depth = 0
    for k in range(close_idx, min_idx - 1, -1):
        t = tokens[k][1]
        if t == close_ch:
            depth += 1
        elif t == open_ch or (open_ch == "{" and t == "${"):
            depth -= 1
            if depth == 0:
                return k
    return -1


def _is_generic_close_angle(tokens: list[tuple[str, str, int]], gt_idx: int) -> bool:
    """Return True if '>' at gt_idx closes a TS generic argument list (e.g. Array<T>, fn<A, B>)."""
    if gt_idx < 2 or tokens[gt_idx][1] != ">":
        return False
    angle = 0
    paren = brack = brace = 0
    saw_qmark = False
    saw_extends = False
    lt_idx = -1
    for k in range(gt_idx, -1, -1):
        tk, tt, _ = tokens[k]
        if tt == ")":
            paren += 1
            continue
        if tt == "(":
            if paren > 0:
                paren -= 1
                continue
            return False
        if tt == "]":
            brack += 1
            continue
        if tt == "[":
            if brack > 0:
                brack -= 1
                continue
            return False
        if tt == "}":
            brace += 1
            continue
        if tt in ("{", "${"):
            if brace > 0:
                brace -= 1
                continue
            return False
        if paren or brack or brace:
            continue
        if tt == ">":
            angle += 1
        elif tt == "<":
            angle -= 1
            if angle == 0:
                lt_idx = k
                break
        elif tt in _TS_GENERIC_FORBIDDEN_TOKS:
            return False
        elif tt == "?":
            saw_qmark = True
        elif tk == "IDENT" and tt == "extends":
            saw_extends = True
    if lt_idx <= 0 or (saw_qmark and not saw_extends):
        return False
    pk, pt, _ = tokens[lt_idx - 1]
    if pk == "IDENT" and pt not in _TS_NON_GENERIC_PREV_KWS:
        return True
    return pt in ("]", ")")


def _is_control_flow_paren_close(tokens: list[tuple[str, str, int]], close_idx: int) -> bool:
    """Return True if ')' at close_idx closes an if/while/for/with condition."""
    open_idx = _find_matching_backward(tokens, close_idx, 0, "(", ")")
    if open_idx <= 0:
        return False
    pk, pt, _ = tokens[open_idx - 1]
    return pk == "IDENT" and pt in ("if", "while", "for", "with")


def _in_ternary_or_case(tokens: list[tuple[str, str, int]], idx: int) -> bool:
    """Return True if IDENT at idx (followed by ':') is inside an unmatched ternary '?' or 'case' clause."""
    paren = brack = brace = 0
    colon_debt = 0
    for k in range(idx - 1, -1, -1):
        tk, tt, _ = tokens[k]
        if tt == ")":
            paren += 1
            continue
        if tt == "(":
            if paren > 0:
                paren -= 1
                continue
            return False
        if tt == "]":
            brack += 1
            continue
        if tt == "[":
            if brack > 0:
                brack -= 1
                continue
            return False
        if tt == "}":
            brace += 1
            continue
        if tt in ("{", "${"):
            if brace > 0:
                brace -= 1
                continue
            return False
        if paren or brack or brace:
            continue
        if tt == ";":
            return False
        if tk == "IDENT":
            if tt == "case":
                return True
            if tt in ("function", "class", "interface", "type", "enum", "import", "export", "if", "for", "while", "switch", "try", "catch", "finally"):
                return False
        elif tt == ":":
            colon_debt += 1
        elif tt == "?":
            if colon_debt > 0:
                colon_debt -= 1
            else:
                return True
    return False


def _is_destructured_param_binding(tokens: list[tuple[str, str, int]], idx: int) -> bool:
    """Return True if IDENT at idx is a binding name inside a typed destructured param `({ window }: Type)`."""
    n = len(tokens)
    prev = tokens[idx - 1][1] if idx > 0 else ""
    nxt = tokens[idx + 1][1] if idx + 1 < n else ""
    if prev not in ("{", ",") or nxt not in (",", "}", "="):
        return False
    paren = brack = brace = 0
    open_c = -1
    for k in range(idx - 1, -1, -1):
        tt = tokens[k][1]
        if tt == ")":
            paren += 1
        elif tt == "(":
            if paren > 0:
                paren -= 1
            else:
                return False
        elif tt == "]":
            brack += 1
        elif tt == "[":
            if brack > 0:
                brack -= 1
            else:
                return False
        elif tt == "}":
            brace += 1
        elif tt in ("{", "${"):
            if brace > 0:
                brace -= 1
            else:
                open_c = k
                break
        elif paren == 0 and brack == 0 and brace == 0 and tt == ";":
            return False
    if open_c <= 0 or tokens[open_c - 1][1] not in ("(", ","):
        return False
    close_c = _find_matching_forward(tokens, open_c, "{", "}", limit=128)
    return close_c != -1 and close_c + 1 < n and tokens[close_c + 1][1] == ":"


def _strip_ts_wrappers(tokens: list[tuple[str, str, int]], start: int, end: int) -> tuple[int, int]:
    """Strip outer balanced parens, leading <Type> casts, trailing same-line '!', and depth-0 as/satisfies."""
    while start <= end:
        changed = False
        # Strip outer balanced parentheses
        if tokens[start][1] == "(" and tokens[end][1] == ")":
            if _find_matching_forward(tokens, start, "(", ")", limit=(end - start + 1)) == end:
                start += 1
                end -= 1
                changed = True
                continue
        # Strip leading TS angle-bracket cast(s) <Type>expr
        if tokens[start][1] == "<":
            a_d = 0
            k = start
            while k <= end:
                if tokens[k][1] == "<":
                    a_d += 1
                elif tokens[k][1] == ">":
                    a_d -= 1
                    if a_d == 0:
                        if k < end:
                            start = k + 1
                            changed = True
                        break
                k += 1
            if changed:
                continue
        # Strip trailing same-line TS non-null assertion '!'
        if tokens[end][0] == "PUNCT" and tokens[end][1] == "!" and end > start and tokens[end - 1][2] == tokens[end][2]:
            end -= 1
            changed = True
            continue
        # Strip trailing TS `as <Type>` / `satisfies <Type>` at depth 0
        p_d = b_d = c_d = a_d = 0
        for k in range(start, end + 1):
            tk, tt, _ = tokens[k]
            if tt == "(":
                p_d += 1
            elif tt == ")" and p_d > 0:
                p_d -= 1
            elif tt == "[":
                b_d += 1
            elif tt == "]" and b_d > 0:
                b_d -= 1
            elif tt in ("{", "${"):
                c_d += 1
            elif tt == "}" and c_d > 0:
                c_d -= 1
            elif tt == "<":
                a_d += 1
            elif tt == ">" and a_d > 0:
                a_d -= 1
            elif p_d == 0 and b_d == 0 and c_d == 0 and a_d == 0 and tk == "IDENT" and tt in ("as", "satisfies"):
                end = k - 1
                changed = True
                break
        if not changed:
            break
    return start, end


def _eval_static_str_expr(tokens: list[tuple[str, str, int]], start: int, end: int, _depth: int = 0) -> str | None:
    """Evaluate a static JS/TS string expression (literals, parens, as/satisfies, '+', static templates)."""
    if start > end or _depth > 16:
        return None
    start, end = _strip_ts_wrappers(tokens, start, end)
    if start > end:
        return None

    # Single string or plain template literal
    if start == end:
        if tokens[start][0] in ("STR", "TPL_PLAIN"):
            return tokens[start][1]
        return None

    # Static string concatenation at depth 0: "win" + "dow"
    p_d = b_d = c_d = 0
    plus_idxs: list[int] = []
    for k in range(start, end + 1):
        tt = tokens[k][1]
        if tt == "(":
            p_d += 1
        elif tt == ")" and p_d > 0:
            p_d -= 1
        elif tt == "[":
            b_d += 1
        elif tt == "]" and b_d > 0:
            b_d -= 1
        elif tt in ("{", "${"):
            c_d += 1
        elif tt == "}" and c_d > 0:
            c_d -= 1
        elif p_d == 0 and b_d == 0 and c_d == 0 and tokens[k][0] == "PUNCT" and tt == "+":
            plus_idxs.append(k)
    if plus_idxs:
        parts: list[str] = []
        seg_start = start
        for p_idx in (*plus_idxs, end + 1):
            val = _eval_static_str_expr(tokens, seg_start, p_idx - 1, _depth + 1)
            if val is None:
                return None
            parts.append(val)
            seg_start = p_idx + 1
        return "".join(parts)

    # Static interpolated template literal: `win${""}dow`
    if tokens[start][0] == "TPL_HEAD":
        parts = [tokens[start][1]]
        k = start + 1
        while k <= end:
            if tokens[k][0] != "PUNCT" or tokens[k][1] != "${":
                return None
            close_b = _find_matching_forward(tokens, k, "{", "}", limit=(end - k + 1))
            if close_b == -1 or close_b >= end:
                return None
            inner = _eval_static_str_expr(tokens, k + 1, close_b - 1, _depth + 1)
            if inner is None:
                return None
            parts.append(inner)
            k = close_b + 1
            if tokens[k][0] == "TPL_TAIL" and k == end:
                parts.append(tokens[k][1])
                return "".join(parts)
            if tokens[k][0] == "TPL_MID":
                parts.append(tokens[k][1])
                k += 1
                continue
            return None

    return None


def _split_top_level_ops(tokens: list[tuple[str, str, int]], start: int, end: int, ops: frozenset[str]) -> list[tuple[int, int]]:
    """Split tokens[start..end] on depth-0 PUNCT tokens in ops, respecting generic <...> in TS casts/assertions."""
    p_d = b_d = c_d = a_d = 0
    in_type = False
    splits: list[int] = []
    for k in range(start, end + 1):
        tk, tt, _ = tokens[k]
        if tt == "(":
            p_d += 1
        elif tt == ")" and p_d > 0:
            p_d -= 1
        elif tt == "[":
            b_d += 1
        elif tt == "]" and b_d > 0:
            b_d -= 1
        elif tt in ("{", "${"):
            c_d += 1
        elif tt == "}" and c_d > 0:
            c_d -= 1
        elif p_d == 0 and b_d == 0 and c_d == 0:
            if tt == "<" and (k == start or in_type or a_d > 0):
                a_d += 1
                continue
            if tt == ">" and a_d > 0:
                a_d -= 1
                continue
            if a_d > 0:
                continue
            if tk == "IDENT" and tt in ("as", "satisfies"):
                in_type = True
                continue
            if tk == "PUNCT" and tt in ops:
                splits.append(k)
                in_type = False
                continue
            if tk == "PUNCT" and tt in (",", "=", "?", ":", "||", "??", "&&"):
                in_type = False
    if not splits:
        return []
    out: list[tuple[int, int]] = []
    seg_start = start
    for sp in (*splits, end + 1):
        out.append((seg_start, sp - 1))
        seg_start = sp + 1
    return out


def _is_global_receiver_expr(tokens: list[tuple[str, str, int]], start: int, end: int, _depth: int = 0) -> bool:
    """Return True if the exact expression slice tokens[start..end] can evaluate to globalThis or self."""
    if start > end or _depth > 24:
        return False

    # Unwrap outer balanced parens first so operators inside are visible at depth 0
    while start <= end and tokens[start][1] == "(" and tokens[end][1] == ")":
        if _find_matching_forward(tokens, start, "(", ")", limit=(end - start + 1)) == end:
            start += 1
            end -= 1
        else:
            break
    if start > end:
        return False

    # 1. Comma operator: (a, globalThis) evaluates to rightmost operand
    comma_segs = _split_top_level_ops(tokens, start, end, frozenset({","}))
    if comma_segs:
        return _is_global_receiver_expr(tokens, comma_segs[-1][0], comma_segs[-1][1], _depth + 1)

    # 2. Assignment operator: (g = globalThis) evaluates to RHS
    assign_segs = _split_top_level_ops(tokens, start, end, frozenset({"="}))
    if assign_segs:
        return _is_global_receiver_expr(tokens, assign_segs[-1][0], assign_segs[-1][1], _depth + 1)

    # 3. Ternary conditional: (cond ? A : B) can evaluate to either A or B
    #    Skip TS conditional type `?` after `as ... extends` / `satisfies ... extends` and generic `<...>`.
    p_d = b_d = c_d = a_d = 0
    q_idx = -1
    q_depth = 0
    colon_idx = -1
    saw_type_assert = False
    saw_extends = False
    for k in range(start, end + 1):
        tk, tt, _ = tokens[k]
        if tt == "(":
            p_d += 1
        elif tt == ")" and p_d > 0:
            p_d -= 1
        elif tt == "[":
            b_d += 1
        elif tt == "]" and b_d > 0:
            b_d -= 1
        elif tt in ("{", "${"):
            c_d += 1
        elif tt == "}" and c_d > 0:
            c_d -= 1
        elif p_d == 0 and b_d == 0 and c_d == 0:
            if tt == "<" and (k == start or saw_type_assert or a_d > 0):
                a_d += 1
                continue
            if tt == ">" and a_d > 0:
                a_d -= 1
                continue
            if a_d > 0:
                continue
            if q_idx == -1 and tk == "IDENT":
                if tt in ("as", "satisfies"):
                    saw_type_assert = True
                elif saw_type_assert and tt == "extends":
                    saw_extends = True
            elif tk == "PUNCT":
                if tt == "?":
                    if q_idx == -1:
                        if saw_type_assert and saw_extends:
                            break
                        q_idx = k
                    else:
                        q_depth += 1
                elif tt == ":" and q_idx != -1:
                    if q_depth == 0:
                        colon_idx = k
                        break
                    q_depth -= 1
    if q_idx != -1 and colon_idx != -1:
        return (
            _is_global_receiver_expr(tokens, q_idx + 1, colon_idx - 1, _depth + 1)
            or _is_global_receiver_expr(tokens, colon_idx + 1, end, _depth + 1)
        )

    # 4. Logical OR / nullish coalescing: (globalThis || other) or (other ?? globalThis)
    or_segs = _split_top_level_ops(tokens, start, end, frozenset({"||", "??"}))
    if or_segs:
        return any(_is_global_receiver_expr(tokens, s, e, _depth + 1) for s, e in or_segs)

    # 5. Logical AND: (ok && globalThis) evaluates to rightmost operand (globalThis && other -> other)
    and_segs = _split_top_level_ops(tokens, start, end, frozenset({"&&"}))
    if and_segs:
        return _is_global_receiver_expr(tokens, and_segs[-1][0], and_segs[-1][1], _depth + 1)

    # 6. Strip TS casts / assertions / postfix '!' / inner parens
    s2, e2 = _strip_ts_wrappers(tokens, start, end)
    if s2 > e2:
        return False
    if (s2, e2) != (start, end):
        return _is_global_receiver_expr(tokens, s2, e2, _depth + 1)

    return _is_global_receiver(tokens, e2, s2, require_exact_start=True, _depth=_depth + 1)


def _is_global_receiver(
    tokens: list[tuple[str, str, int]],
    end_idx: int,
    min_idx: int = 0,
    *,
    require_exact_start: bool = False,
    _depth: int = 0,
) -> bool:
    """Return True if the expression ending at tokens[end_idx] refers to globalThis or self."""
    if end_idx < min_idx or end_idx >= len(tokens) or _depth > 24:
        return False
    kind, text, ln = tokens[end_idx]

    # Postfix TypeScript non-null assertion on same line: globalThis!["window"]
    if kind == "PUNCT" and text == "!" and end_idx > min_idx and tokens[end_idx - 1][2] == ln:
        return _is_global_receiver(tokens, end_idx - 1, min_idx, require_exact_start=require_exact_start, _depth=_depth + 1)

    # Direct or chained globalThis / self identifier: globalThis, self, globalThis.self, self?.globalThis
    if kind == "IDENT" and text in ("globalThis", "self"):
        if end_idx == min_idx:
            return True
        prev_kind, prev_text, _ = tokens[end_idx - 1]
        if prev_text in (".", "?."):
            return _is_global_receiver(tokens, end_idx - 2, min_idx, require_exact_start=require_exact_start, _depth=_depth + 1)
        if require_exact_start:
            return False
        if prev_kind == "IDENT" and prev_text in ("function", "class", "interface", "type", "enum", "import", "as", "satisfies"):
            return False
        return True

    # Chained bracketed self/globalThis: globalThis["self"]["window"], globalThis[("se"+"lf")]?.["document"]
    if kind == "PUNCT" and text == "]":
        open_b = _find_matching_backward(tokens, end_idx, min_idx, "[", "]")
        if open_b != -1 and open_b > min_idx:
            key = _eval_static_str_expr(tokens, open_b + 1, end_idx - 1)
            if key in ("globalThis", "self"):
                prev_idx = open_b - 2 if (open_b - 2 >= min_idx and tokens[open_b - 1][1] == "?.") else open_b - 1
                return _is_global_receiver(tokens, prev_idx, min_idx, require_exact_start=require_exact_start, _depth=_depth + 1)
        return False

    # Parenthesized receiver or TS cast: (globalThis)["window"], (self satisfies any)?.["document"], (<any>globalThis)["window"]
    if kind == "PUNCT" and text == ")":
        open_idx = _find_matching_backward(tokens, end_idx, min_idx, "(", ")")
        if open_idx == -1:
            return False
        if open_idx > min_idx:
            if require_exact_start:
                return False
            before_kind, before_text, _ = tokens[open_idx - 1]
            if before_text == ">":
                if _is_generic_close_angle(tokens, open_idx - 1):
                    return False
            elif before_text == ")":
                if not _is_control_flow_paren_close(tokens, open_idx - 1):
                    return False
            elif not (before_kind in ("PUNCT", "IDENT") and before_text in _TS_GROUP_PAREN_PREV):
                return False
        return _is_global_receiver_expr(tokens, open_idx + 1, end_idx - 1, _depth + 1)

    return False


def _collect_destructured_keys(
    tokens: list[tuple[str, str, int]],
    start: int,
    end: int,
    out: list[tuple[str, int]],
    _depth: int = 0,
) -> None:
    """Collect top-level destructured property keys from `{ ... }` (recursing into nested self/globalThis)."""
    if start > end or _depth > 8:
        return
    k = start
    while k <= end:
        # Skip rest element `...rest`
        if tokens[k][1] == "...":
            pass
        else:
            key: str | None = None
            key_ln = tokens[k][2]
            after = k + 1
            if tokens[k][1] == "[":
                cb = _find_matching_forward(tokens, k, "[", "]", limit=(end - k + 1))
                if cb != -1 and cb <= end:
                    key = _eval_static_str_expr(tokens, k + 1, cb - 1)
                    after = cb + 1
            elif tokens[k][0] in ("IDENT", "STR", "TPL_PLAIN"):
                key = tokens[k][1]
            if key:
                out.append((key, key_ln))
                if key in ("globalThis", "self") and after + 1 <= end and tokens[after][1] == ":" and tokens[after + 1][1] == "{":
                    nested_close = _find_matching_forward(tokens, after + 1, "{", "}", limit=(end - after))
                    if nested_close != -1 and nested_close <= end:
                        _collect_destructured_keys(tokens, after + 2, nested_close - 1, out, _depth + 1)
        # Advance to next depth-0 comma
        p_d = b_d = c_d = 0
        while k <= end:
            tt = tokens[k][1]
            if tt == "(":
                p_d += 1
            elif tt == ")" and p_d > 0:
                p_d -= 1
            elif tt == "[":
                b_d += 1
            elif tt == "]" and b_d > 0:
                b_d -= 1
            elif tt in ("{", "${"):
                c_d += 1
            elif tt == "}" and c_d > 0:
                c_d -= 1
            elif p_d == 0 and b_d == 0 and c_d == 0 and tt == ",":
                k += 1
                break
            k += 1


def _extract_ts_js(rel_posix: str, source: str, known_files: set[str]) -> tuple[list[ExtractedImport], list[tuple[str, int]]]:
    tokens = _ts_tokenize_with_strings(source.lstrip("\ufeff"))
    imports: list[ExtractedImport] = []
    globals_found: list[tuple[str, int]] = []
    n = len(tokens)

    # 1. Token-level import extraction (immune to strings/comments/import.meta/ASI bleed)
    i = 0
    while i < n:
        kind, text, ln = tokens[i]
        prev = tokens[i - 1][1] if i > 0 else ""
        if kind == "IDENT" and text == "import" and prev not in (".", "?."):
            # import.meta.* is a meta-property, never an import statement
            if i + 1 < n and tokens[i + 1][1] == ".":
                i += 2
                continue
            if i + 1 < n and tokens[i + 1][0] == "STR":
                spec = tokens[i + 1][1]
                cands, pkg = _ts_resolve_specifier(rel_posix, spec, known_files)
                imports.append(ExtractedImport(spec, ln, cands, pkg, lazy=False))
                i += 2
                continue
            if i + 2 < n and tokens[i + 1][1] == "(" and tokens[i + 2][0] in ("STR", "TPL_PLAIN"):
                spec = tokens[i + 2][1]
                cands, pkg = _ts_resolve_specifier(rel_posix, spec, known_files)
                imports.append(ExtractedImport(spec, ln, cands, pkg, lazy=True))
                i += 3
                continue
            # import [type] ... from "..."
            j = i + 1
            brace_d = 0
            while j < n:
                jk, jt, _ = tokens[j]
                if jt == "{":
                    brace_d += 1
                elif jt == "}" and brace_d > 0:
                    brace_d -= 1
                elif brace_d == 0:
                    if jt in (";", "="):
                        break
                    if jk == "IDENT" and jt in _TS_STMT_STOP_KWS:
                        break
                    if jk == "IDENT" and jt == "from" and j + 1 < n and tokens[j + 1][0] == "STR":
                        spec = tokens[j + 1][1]
                        cands, pkg = _ts_resolve_specifier(rel_posix, spec, known_files)
                        imports.append(ExtractedImport(spec, ln, cands, pkg, lazy=False))
                        i = j + 2
                        break
                j += 1
            else:
                i += 1
                continue
            if j < n and not (tokens[j][0] == "IDENT" and tokens[j][1] == "from"):
                i += 1
            continue

        if kind == "IDENT" and text == "export" and prev not in (".", "?."):
            j = i + 1
            if j < n and tokens[j][0] == "IDENT" and tokens[j][1] == "type":
                j += 1
            if j < n and tokens[j][1] in ("*", "{"):
                brace_d = 0
                found_reexport = False
                while j < n:
                    jk, jt, _ = tokens[j]
                    if jt == "{":
                        brace_d += 1
                    elif jt == "}" and brace_d > 0:
                        brace_d -= 1
                        if brace_d == 0:
                            # export { a, b } without 'from' ends right after '}'
                            if not (j + 1 < n and tokens[j + 1][0] == "IDENT" and tokens[j + 1][1] == "from"):
                                break
                    elif brace_d == 0:
                        if jt in (";", "="):
                            break
                        if jk == "IDENT" and jt in _TS_STMT_STOP_KWS:
                            break
                        if jk == "IDENT" and jt == "from" and j + 1 < n and tokens[j + 1][0] == "STR":
                            spec = tokens[j + 1][1]
                            cands, pkg = _ts_resolve_specifier(rel_posix, spec, known_files)
                            imports.append(ExtractedImport(spec, ln, cands, pkg, lazy=False))
                            i = j + 2
                            found_reexport = True
                            break
                    j += 1
                if not found_reexport:
                    i += 1
                continue

        if kind == "IDENT" and text == "require" and prev not in (".", "?."):
            if i + 3 < n and tokens[i + 1][1] == "(" and tokens[i + 2][0] in ("STR", "TPL_PLAIN") and tokens[i + 3][1] == ")":
                spec = tokens[i + 2][1]
                cands, pkg = _ts_resolve_specifier(rel_posix, spec, known_files)
                imports.append(ExtractedImport(spec, ln, cands, pkg, lazy=False))
                i += 4
                continue
        i += 1

    # 2. Token-level forbidden global detection
    for idx, (kind, text, ln) in enumerate(tokens):
        if kind == "PUNCT" and text == "[":
            # Catch bracketed global property access: globalThis["window"], self?.["document"],
            # globalThis[("window")], globalThis["win" + "dow"], globalThis["\x77indow"], (globalThis satisfies any)["window"]
            if idx >= 1:
                close_b = _find_matching_forward(tokens, idx, "[", "]", limit=64)
                if close_b != -1 and close_b > idx + 1:
                    recv_idx = idx - 2 if (idx >= 2 and tokens[idx - 1][1] == "?.") else idx - 1
                    if _is_global_receiver(tokens, recv_idx):
                        key = _eval_static_str_expr(tokens, idx + 1, close_b - 1)
                        if key:
                            globals_found.append((key, ln))
            continue
        if kind == "PUNCT" and text == "{":
            # Catch destructuring from globalThis / self: const { document: doc } = globalThis; const { ["window"]: w } = self;
            prev_before_brace = tokens[idx - 1][1] if idx > 0 else ""
            is_destruct_start = prev_before_brace in ("const", "let", "var", "(", ",", "[", "=")
            if not is_destruct_start and prev_before_brace == ":" and idx >= 3:
                # Nested destructuring default `{ a: { document: doc } = globalThis } = opts` (never `const x: { ... } = self` or class fields)
                key_idx = idx - 2
                if tokens[key_idx][1] == "]":
                    key_idx = _find_matching_backward(tokens, key_idx, 0, "[", "]")
                if key_idx > 0 and tokens[key_idx - 1][1] in ("{", ","):
                    p_d = b_d = c_d = 0
                    outer_open = -1
                    for k in range(key_idx - 1, -1, -1):
                        tt = tokens[k][1]
                        if tt == ")":
                            p_d += 1
                        elif tt == "(":
                            if p_d > 0:
                                p_d -= 1
                            else:
                                break
                        elif tt == "]":
                            b_d += 1
                        elif tt == "[":
                            if b_d > 0:
                                b_d -= 1
                            else:
                                break
                        elif tt == "}":
                            c_d += 1
                        elif tt in ("{", "${"):
                            if c_d > 0:
                                c_d -= 1
                            else:
                                outer_open = k
                                break
                        elif p_d == 0 and b_d == 0 and c_d == 0 and tt == ";":
                            break
                    if outer_open > 0 and tokens[outer_open - 1][1] in ("const", "let", "var", "(", ",", "[", "=", ":"):
                        is_destruct_start = True
            if is_destruct_start:
                close_c = _find_matching_forward(tokens, idx, "{", "}", limit=256)
                if close_c != -1 and close_c + 2 < n:
                    eq_idx = close_c + 1
                    if tokens[eq_idx][1] == ":":
                        # Skip TS type annotation on destructured binding before '='
                        p_d = b_d = c_d = a_d = 0
                        eq_idx += 1
                        while eq_idx < n:
                            etk, ett, _ = tokens[eq_idx]
                            if ett == "(":
                                p_d += 1
                            elif ett == ")" and p_d > 0:
                                p_d -= 1
                            elif ett == "[":
                                b_d += 1
                            elif ett == "]" and b_d > 0:
                                b_d -= 1
                            elif ett in ("{", "${"):
                                c_d += 1
                            elif ett == "}" and c_d > 0:
                                c_d -= 1
                            elif ett == "<":
                                a_d += 1
                            elif ett == ">" and a_d > 0:
                                a_d -= 1
                            elif p_d == 0 and b_d == 0 and c_d == 0 and a_d == 0:
                                if ett == "=":
                                    break
                                if ett in (";", "=>", ")", "]", "}") or (etk == "IDENT" and ett in _TS_STMT_STOP_KWS):
                                    eq_idx = n
                                    break
                            eq_idx += 1
                    if eq_idx < n and tokens[eq_idx][1] == "=" and eq_idx + 1 < n:
                        rhs_start = eq_idx + 1
                        rhs_end = rhs_start
                        p_d = b_d = c_d = 0
                        prev_rhs_ln = tokens[rhs_start][2]
                        while rhs_end < n:
                            rtk, rtt, rln = tokens[rhs_end]
                            if p_d == 0 and b_d == 0 and c_d == 0:
                                if rtt in (";", ",", ")", "]", "}"):
                                    break
                                if rhs_end > rhs_start and rln > prev_rhs_ln and rtk == "IDENT" and rtt in _TS_STMT_STOP_KWS:
                                    break
                            if rtt == "(":
                                p_d += 1
                            elif rtt == ")" and p_d > 0:
                                p_d -= 1
                            elif rtt == "[":
                                b_d += 1
                            elif rtt == "]" and b_d > 0:
                                b_d -= 1
                            elif rtt in ("{", "${"):
                                c_d += 1
                            elif rtt == "}" and c_d > 0:
                                c_d -= 1
                            prev_rhs_ln = rln
                            rhs_end += 1
                        if rhs_end > rhs_start and _is_global_receiver_expr(tokens, rhs_start, rhs_end - 1):
                            _collect_destructured_keys(tokens, idx + 1, close_c - 1, globals_found)
            continue
        if kind != "IDENT":
            continue
        prev = tokens[idx - 1][1] if idx > 0 else ""
        prev_ln = tokens[idx - 1][2] if idx > 0 else 0
        nxt = tokens[idx + 1][1] if idx + 1 < n else ""
        nxt2 = tokens[idx + 2][1] if idx + 2 < n else ""
        if prev in (".", "?."):
            if _is_global_receiver(tokens, idx - 2):
                globals_found.append((text, ln))
            continue
        if prev in ("function", "class", "interface", "type", "enum", "import", "as"):
            continue
        is_prop_decl = nxt == ":" or (nxt == "?" and nxt2 == ":")
        if is_prop_decl:
            if prev in ("{", "(", "[", ",", ";", "...", "readonly", "public", "private", "protected", "static", "abstract", "override", "declare"):
                continue
            if idx > 0 and prev_ln < ln:
                # Multiline interface/class property without semicolons vs multiline ternary/case expression
                is_expr_cont = prev in _TS_EXPR_PREV
                if not is_expr_cont and prev == "void":
                    is_expr_cont = _in_ternary_or_case(tokens, idx) or (
                        idx < 2 or tokens[idx - 2][1] not in (":", "=>", "|", "&", "<", ",")
                    )
                elif not is_expr_cont and prev == ">":
                    is_expr_cont = _in_ternary_or_case(tokens, idx) or not _is_generic_close_angle(tokens, idx - 1)
                if not is_expr_cont:
                    continue
        if _is_destructured_param_binding(tokens, idx):
            continue
        globals_found.append((text, ln))

    return imports, globals_found


def _expand_rust_use_tree(tree: str) -> list[str]:
    tree = tree.strip().rstrip(";").strip()
    if not tree:
        return []
    brace = tree.find("{")
    if brace == -1:
        # Strip 'as alias'
        path = re.split(r"\s+as\s+", tree, maxsplit=1)[0].strip()
        return [path] if path else []
    prefix = tree[:brace].strip()
    # Find matching closing brace
    depth = 0
    end_brace = -1
    for i in range(brace, len(tree)):
        if tree[i] == "{":
            depth += 1
        elif tree[i] == "}":
            depth -= 1
            if depth == 0:
                end_brace = i
                break
    if end_brace == -1:
        return [prefix.rstrip(":")]
    inner = tree[brace + 1 : end_brace]
    # Split inner on top-level commas
    parts: list[str] = []
    cur: list[str] = []
    d = 0
    for ch in inner:
        if ch == "{":
            d += 1
        elif ch == "}":
            d -= 1
        if ch == "," and d == 0:
            parts.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    if cur:
        parts.append("".join(cur).strip())

    out: list[str] = []
    for p in parts:
        if not p:
            continue
        for sub in _expand_rust_use_tree(p):
            if sub == "self":
                out.append(prefix.rstrip(":"))
            elif prefix:
                out.append(f"{prefix}{sub}")
            else:
                out.append(sub)
    return out


def _rust_crate_src_root(rel_posix: str) -> str:
    parts = rel_posix.split("/")
    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "src":
            return "/".join(parts[: idx + 1])
    return posixpath.dirname(rel_posix)


_RUST_USE_RE = re.compile(r"(?<![#\w.])\buse\s+([^;]+);")
_RUST_INLINE_PATH_RE = re.compile(r"(?<![A-Za-z0-9_:])\b(?:crate|super)(?:::[A-Za-z_][A-Za-z0-9_]*)+")


def _rust_resolve_internal(
    segs: list[str],
    crate_src: str,
    mod_dir: str,
    known_files: set[str],
) -> tuple[str, ...]:
    head = segs[0]
    if head == "crate":
        base = crate_src
        rest = segs[1:]
    elif head == "self":
        base = mod_dir
        rest = segs[1:]
    else:
        # Handle arbitrarily nested super::super::... relative to exact Rust module dir
        base = mod_dir
        idx = 0
        while idx < len(segs) and segs[idx] == "super":
            base = posixpath.dirname(base)
            idx += 1
        rest = segs[idx:]

    cands: list[str] = []
    # Try longest to shortest module prefixes (since trailing segments may be types/functions)
    for k in range(len(rest), 0, -1):
        sub = "/".join(rest[:k])
        joined = posixpath.normpath(posixpath.join(base, sub)) if base else sub
        cands.extend([f"{joined}.rs", f"{joined}/mod.rs", joined])
    if not rest:
        if not base:
            return ()
        existing = [c for c in (f"{base}.rs", f"{base}/mod.rs") if c in known_files]
        return tuple(existing)
    matched = [c for c in cands if c in known_files]
    return tuple(matched) if matched else tuple(dict.fromkeys(cands))


def _extract_rust(rel_posix: str, source: str, known_files: set[str]) -> tuple[list[ExtractedImport], list[tuple[str, int]]]:
    cleaned = _strip_rust_comments_and_strings(source.lstrip("\ufeff"))
    imports: list[ExtractedImport] = []
    crate_src = _rust_crate_src_root(rel_posix)
    cur_dir = posixpath.dirname(rel_posix)
    fname = posixpath.basename(rel_posix)
    # In Rust, mod.rs/lib.rs/main.rs are their directory's module; foo.rs is child module cur_dir/foo
    if fname in ("mod.rs", "lib.rs", "main.rs"):
        mod_dir = cur_dir
    else:
        stem = fname[:-3] if fname.endswith(".rs") else fname
        mod_dir = f"{cur_dir}/{stem}" if cur_dir else stem

    use_spans: list[tuple[int, int]] = []
    for m in _RUST_USE_RE.finditer(cleaned):
        body = m.group(1)
        if "=" in body:
            continue
        use_spans.append((m.start(), m.end()))
        ln = cleaned.count("\n", 0, m.start()) + 1
        for path in _expand_rust_use_tree(body):
            segs = [s.strip() for s in path.split("::") if s.strip() and s.strip() != "*"]
            if not segs:
                continue
            head = segs[0]
            if head in ("crate", "self", "super"):
                cands = _rust_resolve_internal(segs, crate_src, mod_dir, known_files)
                imports.append(ExtractedImport(path, ln, cands, None, lazy=False))
            else:
                imports.append(ExtractedImport(path, ln, (), head, lazy=False))

    # Also catch fully-qualified inline paths like crate::render::hud::draw() without a `use`
    if use_spans:
        chars = list(cleaned)
        for s_idx, e_idx in use_spans:
            for k in range(s_idx, e_idx):
                if chars[k] != "\n":
                    chars[k] = " "
        no_use = "".join(chars)
    else:
        no_use = cleaned

    for m in _RUST_INLINE_PATH_RE.finditer(no_use):
        path = m.group(0)
        segs = [s for s in path.split("::") if s]
        if len(segs) < 2:
            continue
        ln = no_use.count("\n", 0, m.start()) + 1
        cands = _rust_resolve_internal(segs, crate_src, mod_dir, known_files)
        imports.append(ExtractedImport(path, ln, cands, None, lazy=False))

    return imports, []


def _dart_package_lib_root(rel_posix: str) -> str:
    parts = rel_posix.split("/")
    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] == "lib":
            return "/".join(parts[: idx + 1])
    return "lib"


def _dart_tokenize(source: str) -> list[tuple[str, str, int]]:
    """Tokenize Dart skipping // and /* */ comments while supporting raw and triple-quoted strings."""
    tokens: list[tuple[str, str, int]] = []
    n = len(source)
    i = 0
    line = 1
    while i < n:
        ch = source[i]
        if ch in " \t\r":
            i += 1
            continue
        if ch == "\n":
            line += 1
            i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            i += 2
            while i < n:
                if source[i] == "\n":
                    line += 1
                    i += 1
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    i += 2
                    break
                else:
                    i += 1
            continue
        if ch == "r" and i + 1 < n and source[i + 1] in ('"', "'"):
            start_ln = line
            if source[i + 1 : i + 4] in ('"""', "'''"):
                q3 = source[i + 1 : i + 4]
                i += 4
                pos = source.find(q3, i)
                end = n if pos == -1 else pos
                inner = source[i:end]
                line += inner.count("\n")
                i = n if pos == -1 else pos + 3
                tokens.append(("STR", inner, start_ln))
                continue
            q = source[i + 1]
            i += 2
            start = i
            while i < n and source[i] != q:
                if source[i] == "\n":
                    line += 1
                i += 1
            inner = source[start:i]
            if i < n:
                i += 1
            tokens.append(("STR", inner, start_ln))
            continue
        if source[i : i + 3] in ('"""', "'''"):
            q3 = source[i : i + 3]
            start_ln = line
            i += 3
            buf: list[str] = []
            while i < n:
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    buf.append(source[i + 1])
                    i += 2
                    continue
                if source[i : i + 3] == q3:
                    i += 3
                    break
                if source[i] == "\n":
                    line += 1
                buf.append(source[i])
                i += 1
            tokens.append(("STR", "".join(buf), start_ln))
            continue
        if ch in ('"', "'"):
            q = ch
            start_ln = line
            i += 1
            buf = []
            while i < n and source[i] != q:
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    buf.append(source[i + 1])
                    i += 2
                    continue
                if source[i] == "\n":
                    line += 1
                buf.append(source[i])
                i += 1
            if i < n:
                i += 1
            tokens.append(("STR", "".join(buf), start_ln))
            continue
        if ch.isalpha() or ch in "_$":
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_$"):
                i += 1
            tokens.append(("IDENT", source[start:i], line))
            continue
        if ch.isdigit():
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_."):
                i += 1
            tokens.append(("NUM", "0", line))
            continue
        if i + 1 < n and source[i : i + 2] == "?.":
            tokens.append(("PUNCT", "?.", line))
            i += 2
            continue
        tokens.append(("PUNCT", ch, line))
        i += 1
    return tokens


def _extract_dart(rel_posix: str, source: str, known_files: set[str]) -> tuple[list[ExtractedImport], list[tuple[str, int]]]:
    tokens = _dart_tokenize(source.lstrip("\ufeff"))
    imports: list[ExtractedImport] = []
    cur_dir = posixpath.dirname(rel_posix)
    lib_root = _dart_package_lib_root(rel_posix)
    n = len(tokens)
    for i in range(n - 1):
        kind, text, ln = tokens[i]
        prev = tokens[i - 1][1] if i > 0 else ""
        if kind == "IDENT" and text in ("import", "export", "part") and prev not in (".", "?.") and tokens[i + 1][0] == "STR":
            spec = tokens[i + 1][1]
            # Check for `deferred as ...;` lazy Dart import
            lazy = False
            if text == "import":
                j = i + 2
                while j < n and tokens[j][1] != ";":
                    if tokens[j][0] == "IDENT" and tokens[j][1] == "deferred":
                        lazy = True
                        break
                    j += 1
            if spec.startswith("dart:"):
                imports.append(ExtractedImport(spec, ln, (), spec, lazy=lazy))
            elif spec.startswith("package:"):
                pkg_body = spec[len("package:") :]
                pkg, _, sub = pkg_body.partition("/")
                cands_list: list[str] = []
                if sub:
                    for root_cand in dict.fromkeys((lib_root, "lib")):
                        cand = f"{root_cand}/{sub}"
                        if cand in known_files:
                            cands_list.append(cand)
                imports.append(ExtractedImport(spec, ln, tuple(cands_list), pkg, lazy=lazy))
            else:
                joined = posixpath.normpath(posixpath.join(cur_dir, spec))
                imports.append(ExtractedImport(spec, ln, (joined,), None, lazy=lazy))
    return imports, []


# ---------------------------------------------------------------------------
# Core validation engine
# ---------------------------------------------------------------------------

_ALLOWED_ROOT_KEYS = frozenset({"layers", "allowed_top_level_dirs", "ignore_top_level_dirs", "ignore_globs"})
_ALLOWED_LAYER_KEYS = frozenset({
    "globs",
    "allowed_imports",
    "forbidden_imports",
    "forbidden_external_packages",
    "forbidden_globals",
    "allow_lazy_imports",
})


def _validate_config(config: Any) -> list[LayerViolation]:
    errs: list[LayerViolation] = []
    if not isinstance(config, dict):
        return [LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, "layer config root must be a JSON object")]
    extra_root = set(config.keys()) - _ALLOWED_ROOT_KEYS
    if extra_root:
        errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"unexpected top-level config keys: {sorted(extra_root)}"))
    layers = config.get("layers")
    if not isinstance(layers, dict) or not layers:
        return errs + [LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, "'layers' must be a non-empty JSON object")]

    layer_names = set(layers.keys())
    for name, spec in layers.items():
        if not isinstance(spec, dict):
            errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"layer {name!r} must be an object"))
            continue
        extra_layer = set(spec.keys()) - _ALLOWED_LAYER_KEYS
        if extra_layer:
            errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"layer {name!r} has unexpected keys: {sorted(extra_layer)}"))
        globs = spec.get("globs")
        if not isinstance(globs, list) or not globs or not all(isinstance(g, str) and g.strip() for g in globs):
            errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"layer {name!r} must define non-empty string list 'globs'"))
        for key in ("allowed_imports", "forbidden_imports"):
            val = spec.get(key)
            if val is not None:
                if not isinstance(val, list) or not all(isinstance(x, str) for x in val):
                    errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"layer {name!r}.{key} must be a list of layer names"))
                else:
                    for ref in val:
                        if ref not in layer_names:
                            errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"layer {name!r}.{key} references unknown layer {ref!r}"))
        for key in ("forbidden_external_packages", "forbidden_globals", "allow_lazy_imports"):
            val = spec.get(key)
            if val is not None and (not isinstance(val, list) or not all(isinstance(x, str) and x.strip() for x in val)):
                errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"layer {name!r}.{key} must be a list of non-empty strings"))

    for key in ("allowed_top_level_dirs", "ignore_top_level_dirs", "ignore_globs"):
        val = config.get(key)
        if val is not None and (not isinstance(val, list) or not all(isinstance(d, str) and d.strip() for d in val)):
            errs.append(LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", "", 0, f"{key} must be a list of non-empty strings"))
    return errs


def _discover_files(root: Path, ignore_res: list[re.Pattern[str]]) -> list[str]:
    found: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root):
        rel_dir = Path(dirpath).relative_to(root).as_posix()
        rel_dir = "" if rel_dir == "." else rel_dir
        kept_dirs: list[str] = []
        for d in sorted(dirnames):
            if d in DEFAULT_IGNORE_DIRS:
                continue
            cand = f"{rel_dir}/{d}" if rel_dir else d
            if any(rx.match(cand) or rx.match(cand + "/") for rx in ignore_res):
                continue
            kept_dirs.append(d)
        dirnames[:] = kept_dirs
        for f in sorted(filenames):
            rel = f"{rel_dir}/{f}" if rel_dir else f
            if any(rx.match(rel) for rx in ignore_res):
                continue
            if Path(f).suffix.lower() in SOURCE_EXTS:
                found.append(rel)
    return found


def verify_layers(root: Path, config: dict[str, Any]) -> dict[str, Any]:
    root = root.resolve()
    if not root.is_dir():
        return {
            "status": "FAIL",
            "files_scanned": 0,
            "layers_defined": 0,
            "violations": [LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", str(root), 0, f"root directory not found: {root}").to_dict()],
        }
    config_errs = _validate_config(config)
    if config_errs:
        return {
            "status": "FAIL",
            "files_scanned": 0,
            "layers_defined": 0,
            "violations": [v.to_dict() for v in config_errs],
        }

    violations: list[LayerViolation] = []

    # 1. Optional top-level directory allowlist (env-rl 'top-level' invariant)
    allowed_top = config.get("allowed_top_level_dirs")
    if allowed_top is not None:
        allowed_set = set(allowed_top)
        ignore_top = set(config.get("ignore_top_level_dirs") or []) | DEFAULT_IGNORE_DIRS
        for child in sorted(root.iterdir()):
            if not child.is_dir():
                continue
            if child.name.startswith(".") or child.name in ignore_top:
                continue
            if child.name not in allowed_set:
                violations.append(
                    LayerViolation(
                        "COOP-E-TOP-LEVEL-DIR",
                        "top-level",
                        child.name,
                        0,
                        f"unexpected top-level directory {child.name!r} (allowed: {sorted(allowed_set)})",
                    )
                )

    ignore_res = [_compile_glob(g) for g in (config.get("ignore_globs") or [])]
    all_files = _discover_files(root, ignore_res)
    known_files = set(all_files)

    layers_cfg: dict[str, dict[str, Any]] = config["layers"]
    layer_res: dict[str, list[re.Pattern[str]]] = {
        name: [_compile_glob(g) for g in spec["globs"]] for name, spec in layers_cfg.items()
    }

    def _layers_for_path(rel_posix: str) -> list[str]:
        return [name for name, rxs in layer_res.items() if any(rx.match(rel_posix) for rx in rxs)]

    files_scanned = 0
    for rel in all_files:
        src_layers = _layers_for_path(rel)
        if not src_layers:
            continue
        files_scanned += 1
        full = root / rel
        try:
            source = full.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            violations.append(LayerViolation("COOP-E-LAYER-PARSE", "parse", rel, 0, f"unable to read fenced source file: {exc}"))
            continue

        ext = full.suffix.lower()
        parse_err: str | None = None
        if ext == ".py":
            imports, globals_used, parse_err = _extract_python(rel, source, known_files)
        elif ext in (".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs"):
            imports, globals_used = _extract_ts_js(rel, source, known_files)
        elif ext == ".rs":
            imports, globals_used = _extract_rust(rel, source, known_files)
        elif ext == ".dart":
            imports, globals_used = _extract_dart(rel, source, known_files)
        else:
            imports, globals_used = [], []
        if parse_err is not None:
            violations.append(LayerViolation("COOP-E-LAYER-PARSE", "parse", rel, 0, parse_err))
            continue

        for src_layer in src_layers:
            spec = layers_cfg[src_layer]
            forbidden_layers = set(spec.get("forbidden_imports") or [])
            allowed_layers = set(spec["allowed_imports"]) if "allowed_imports" in spec else None
            forbidden_pkgs = set(spec.get("forbidden_external_packages") or [])
            allow_lazy = set(spec.get("allow_lazy_imports") or [])
            forbidden_globals = set(spec.get("forbidden_globals") or [])

            for imp in imports:
                # Resolve target layers from any matching candidate path
                target_layers: set[str] = set()
                matched_internal = False
                for cand in imp.resolved_paths:
                    tl = _layers_for_path(cand)
                    if tl:
                        target_layers.update(tl)
                        matched_internal = True
                    elif cand in known_files:
                        matched_internal = True

                # Check forbidden cross-layer imports
                for tl in sorted(target_layers):
                    if tl == src_layer:
                        continue
                    if tl in forbidden_layers:
                        if imp.lazy and tl in allow_lazy:
                            continue
                        violations.append(
                            LayerViolation(
                                "COOP-E-LAYER-BOUNDARY",
                                f"{src_layer}->{tl}",
                                rel,
                                imp.line,
                                f"layer {src_layer!r} forbids importing layer {tl!r} (import: {imp.raw!r})",
                            )
                        )

                # Check strict allowed_imports DAG when declared
                if allowed_layers is not None and matched_internal:
                    permitted = allowed_layers | {src_layer}
                    if target_layers:
                        if not (target_layers & permitted):
                            disallowed = sorted(target_layers - permitted)
                            if not (imp.lazy and set(disallowed).issubset(allow_lazy)):
                                violations.append(
                                    LayerViolation(
                                        "COOP-E-LAYER-BOUNDARY",
                                        f"{src_layer}:allowed_imports",
                                        rel,
                                        imp.line,
                                        f"layer {src_layer!r} may only import {sorted(allowed_layers)}, not {disallowed} (import: {imp.raw!r})",
                                    )
                                )
                    else:
                        violations.append(
                            LayerViolation(
                                "COOP-E-LAYER-BOUNDARY",
                                f"{src_layer}:allowed_imports",
                                rel,
                                imp.line,
                                f"layer {src_layer!r} imported unlayered internal module {imp.raw!r} outside allowed_imports {sorted(allowed_layers)}",
                            )
                        )

                # Check forbidden external packages
                if imp.external_pkg and not target_layers:
                    pkg = imp.external_pkg
                    if pkg in forbidden_pkgs and not (imp.lazy and pkg in allow_lazy):
                        violations.append(
                            LayerViolation(
                                "COOP-E-LAYER-BOUNDARY",
                                f"{src_layer}:external_pkg",
                                rel,
                                imp.line,
                                f"layer {src_layer!r} forbids external package {pkg!r} (import: {imp.raw!r})",
                            )
                        )

            # Check forbidden runtime/DOM globals
            if forbidden_globals:
                seen_global_line: set[tuple[str, int]] = set()
                for g_name, ln in globals_used:
                    if g_name in forbidden_globals and (g_name, ln) not in seen_global_line:
                        seen_global_line.add((g_name, ln))
                        violations.append(
                            LayerViolation(
                                "COOP-E-FORBIDDEN-GLOBAL",
                                f"{src_layer}:forbidden_globals",
                                rel,
                                ln,
                                f"layer {src_layer!r} forbids runtime global {g_name!r}",
                            )
                        )

    return {
        "status": "PASS" if not violations else "FAIL",
        "files_scanned": files_scanned,
        "layers_defined": len(layers_cfg),
        "violations": [v.to_dict() for v in violations],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify declarative architectural import-layer and global fences")
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Repository root directory")
    src_group = parser.add_mutually_exclusive_group(required=True)
    src_group.add_argument("--config", type=Path, help="Path to layers.json manifest")
    src_group.add_argument("--preset", choices=("coop-seam",), help="Built-in layer preset")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit structured JSON output")
    args = parser.parse_args(argv)

    if args.preset == "coop-seam":
        config: Any = COOP_SEAM_PRESET
    else:
        cfg_path = args.config.resolve()
        if not cfg_path.is_file():
            res = {
                "status": "FAIL",
                "files_scanned": 0,
                "layers_defined": 0,
                "violations": [LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", str(args.config), 0, f"config not found: {cfg_path}").to_dict()],
            }
            print(json.dumps(res, indent=2) if args.as_json else f"error[COOP-E-LAYER-MANIFEST]: config not found: {cfg_path}", file=sys.stderr)
            return 1
        try:
            config, dupes = _load_json_no_dupes(cfg_path)
        except json.JSONDecodeError as exc:
            res = {
                "status": "FAIL",
                "files_scanned": 0,
                "layers_defined": 0,
                "violations": [LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", str(args.config), 0, f"invalid JSON: {exc}").to_dict()],
            }
            print(json.dumps(res, indent=2) if args.as_json else f"error[COOP-E-LAYER-MANIFEST]: invalid JSON: {exc}", file=sys.stderr)
            return 1
        if dupes:
            viols = [LayerViolation("COOP-E-LAYER-MANIFEST", "manifest", str(args.config), 0, f"duplicate JSON key {k!r}").to_dict() for k in dupes]
            res = {"status": "FAIL", "files_scanned": 0, "layers_defined": 0, "violations": viols}
            print(json.dumps(res, indent=2) if args.as_json else f"error[COOP-E-LAYER-MANIFEST]: duplicate JSON keys: {dupes}", file=sys.stderr)
            return 1

    res = verify_layers(args.root, config)
    if args.as_json:
        stream = sys.stdout if res["status"] == "PASS" else sys.stderr
        print(json.dumps(res, indent=2), file=stream)
        return 0 if res["status"] == "PASS" else 1

    if res["status"] != "PASS":
        print(f"error[COOP-E-LAYER-BOUNDARY]: {len(res['violations'])} architectural layer violation(s):", file=sys.stderr)
        for v in res["violations"]:
            loc = f"{v['file']}:{v['line']}" if v["line"] else v["file"]
            print(f"  - [{v['code']}] {loc} ({v['rule']}): {v['message']}", file=sys.stderr)
        return 1

    print(f"PASS: verified {res['files_scanned']} files across {res['layers_defined']} layer(s) with 0 violations.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
