#!/usr/bin/env python3
"""Formal-model-to-code AST/symbol drift detector (stdlib-only).

Detects when implementation symbols modelled by TLA+ (.tla) or Dafny (.dfy)
specifications change without a review of the named formal models.

Enforces 6 fail-closed invariants:
  1. AUDIT-E-DRIFT-STALE     - a listed symbol's normalized SHA-256 differs from recorded sha256.
  2. AUDIT-E-DRIFT-SYMBOL    - a listed source file or symbol no longer exists.
  3. AUDIT-E-DRIFT-MODEL     - an entry names a missing/duplicate/invalid model, or names none.
  4. AUDIT-E-DRIFT-ORPHAN    - a formal model in model_dir is not referenced by any entry
                               (unless explicitly justified in manifest "unmodelled_helpers").
  5. AUDIT-E-DRIFT-MANIFEST  - duplicate JSON keys or malformed manifest/entry schema.
  6. AUDIT-E-DRIFT-PATH      - a listed file escapes repository root or is absolute / uses '..'.

With --update, writes refreshed SHA-256 digests ONLY when structural checks (2..6) all pass.

Supported languages (zero external dependencies):
  - Python (.py): stdlib ast + tokenize (strips comments, docstrings, blank lines).
  - Rust (.rs): lexer + item/impl extractor (strips //, ///, nested /* */ comments).
  - TypeScript/JavaScript (.ts, .tsx, .js, .jsx, .mjs, .cjs): lexer + decl/class extractor.
  - Go (.go) and Dart (.dart): lexer + decl/method extractor.

Usage:
  verify_model_drift.py --root <repo> --manifest <path/to/modelled-code.json> [--update] [--json]
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import io
import json
import os
import re
import sys
import tokenize
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_MODEL_EXTS = (".tla", ".dfy")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_LINE_END = re.compile(r"\r\n|\n|\r")
_PY_DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


@dataclass(frozen=True)
class DriftProblem:
    code: str
    message: str
    file: str = ""
    symbol: str = ""
    models: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.file:
            out["file"] = self.file
        if self.symbol:
            out["symbol"] = self.symbol
        if self.models:
            out["models"] = list(self.models)
        return out


@dataclass(frozen=True)
class Tok:
    kind: str  # IDENT, NUM, STR, PUNCT
    text: str
    line: int
    end_line: int = 0

    def __post_init__(self) -> None:
        if self.end_line == 0:
            object.__setattr__(self, "end_line", self.line)


_RUST_RAW_STR_RE = re.compile(r'(?:br|cr|r)(#*)"')
_RUST_BCHAR_RE = re.compile(r"b'(?:\\(?:x[0-9a-fA-F]{2}|.)|[^'\\])'")
_RUST_CHAR_RE = re.compile(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\])'")
_RUST_LIFE_RE = re.compile(r"'[A-Za-z_][A-Za-z0-9_]*")
_RUST_RAWID_RE = re.compile(r"r#[A-Za-z_][A-Za-z0-9_]*")
_VALID_MODEL_EXT_RE = re.compile(r"^\.[A-Za-z0-9_]+$")
_AMBIGUOUS_SENTINEL = "__AMBIGUOUS_SYMBOL__"


# ---------------------------------------------------------------------------
# Python AST + tokenize extractor (exact comment/docstring stripping)
# ---------------------------------------------------------------------------

def _py_target_names(target: ast.expr) -> list[str]:
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, (ast.Tuple, ast.List)):
        return [name for elt in target.elts for name in _py_target_names(elt)]
    if isinstance(target, ast.Starred):
        return _py_target_names(target.value)
    return []


def _py_assigned_names(node: ast.stmt) -> list[str]:
    if isinstance(node, ast.Assign):
        return [name for t in node.targets for name in _py_target_names(t)]
    if isinstance(node, ast.AnnAssign):
        return _py_target_names(node.target)
    return []


def _py_find_symbol(tree: ast.Module, qualname: str) -> ast.stmt | None:
    body: list[ast.stmt] = tree.body
    found: ast.stmt | None = None
    for part in qualname.split("."):
        found = None
        for node in body:
            if (isinstance(node, _PY_DEFS) and node.name == part) or part in _py_assigned_names(node):
                found = node
        if found is None:
            return None
        body = found.body if isinstance(found, ast.ClassDef) else []
    return found


def _py_digest(lines: list[str]) -> str:
    kept = [line.rstrip() for line in lines]
    return hashlib.sha256("\n".join(line for line in kept if line).encode("utf-8")).hexdigest()


def _py_fingerprint_node(source: str, node: ast.stmt) -> str:
    lines = _LINE_END.split(source)
    first = min([node.lineno] + [d.lineno for d in getattr(node, "decorator_list", [])])
    last = node.end_lineno or node.lineno

    def column(line_no: int, utf8_offset: int) -> int:
        return len(lines[line_no - 1].encode("utf-8")[:utf8_offset].decode("utf-8"))

    cuts: dict[int, list[tuple[int, int | None]]] = {}
    for tok in tokenize.generate_tokens(io.StringIO(source, newline=None).readline):
        if tok.type == tokenize.COMMENT:
            cuts.setdefault(tok.start[0], []).append((tok.start[1], None))
    for sub in ast.walk(node):
        if not isinstance(sub, _PY_DEFS) or ast.get_docstring(sub, clean=False) is None:
            continue
        doc = sub.body[0]
        doc_last = doc.end_lineno or doc.lineno
        for no in range(doc.lineno, doc_last + 1):
            begin = column(no, doc.col_offset) if no == doc.lineno else 0
            stop = column(no, doc.end_col_offset or 0) if no == doc_last else None
            cuts.setdefault(no, []).append((begin, stop))

    kept: list[str] = []
    for no in range(first, last + 1):
        line = lines[no - 1]
        for begin, stop in sorted(cuts.get(no, []), reverse=True):
            line = line[:begin] + ("" if stop is None else line[stop:])
        kept.append(line)
    return _py_digest(kept)


def extract_python_fingerprint(rel: str, source: str, qualname: str) -> str | None:
    source = source.lstrip("\ufeff")
    tree = ast.parse(source, filename=rel)
    node = _py_find_symbol(tree, qualname)
    return None if node is None else _py_fingerprint_node(source, node)


# ---------------------------------------------------------------------------
# Token-stream helpers for Rust, TS/JS, Go, Dart
# ---------------------------------------------------------------------------

def _hash_tokens(tokens: list[Tok]) -> str:
    canonical = " ".join(t.text for t in tokens)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _skip_balanced(tokens: list[Tok], idx: int, open_ch: str, close_ch: str) -> int:
    """Given tokens[idx].text == open_ch, return index right after matching close_ch."""
    n = len(tokens)
    depth = 0
    while idx < n:
        t = tokens[idx].text
        if t == open_ch:
            depth += 1
        elif t == close_ch:
            depth -= 1
            if depth == 0:
                return idx + 1
        idx += 1
    return n


# ---------------------------------------------------------------------------
# Rust lexer & symbol extractor (handles nested /* */, raw strings, lifetimes)
# ---------------------------------------------------------------------------

def _tokenize_rust(source: str) -> list[Tok]:
    out: list[Tok] = []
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
        # Line comment //
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
            continue
        # Nested block comment /* ... */
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if source[i] == "\n":
                    line += 1
                    i += 1
                elif source[i] == "/" and i + 1 < n and source[i + 1] == "*":
                    depth += 1
                    i += 2
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        # Raw strings: r"...", r#"..."#, br#"..."#, cr#"..."#
        if ch in ("r", "b", "c"):
            raw_match = _RUST_RAW_STR_RE.match(source, i)
            if raw_match:
                start = i
                start_line = line
                hashes = raw_match.group(1)
                i = raw_match.end()
                closer = '"' + hashes
                pos = source.find(closer, i)
                if pos == -1:
                    text = source[start:]
                    line += text.count("\n")
                    i = n
                else:
                    end = pos + len(closer)
                    text = source[start:end]
                    line += text.count("\n")
                    i = end
                out.append(Tok("STR", text, start_line, line))
                continue
        # Byte/C string b"...", c"..."
        if ch in ("b", "c") and i + 1 < n and source[i + 1] == '"':
            start = i
            start_line = line
            i += 2
            while i < n and source[i] != '"':
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if source[i] == "\n":
                    line += 1
                i += 1
            if i < n:
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        # Normal string "..."
        if ch == '"':
            start = i
            start_line = line
            i += 1
            while i < n and source[i] != '"':
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if source[i] == "\n":
                    line += 1
                i += 1
            if i < n:
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        # Byte char literal b'x' / b'\x22' or char literal 'x' vs lifetime 'a
        if ch == "b" and i + 1 < n and source[i + 1] == "'":
            m = _RUST_BCHAR_RE.match(source, i)
            if m:
                out.append(Tok("STR", m.group(0), line))
                i = m.end()
                continue
        if ch == "'":
            m_char = _RUST_CHAR_RE.match(source, i)
            if m_char:
                out.append(Tok("STR", m_char.group(0), line))
                i = m_char.end()
                continue
            m_life = _RUST_LIFE_RE.match(source, i)
            if m_life:
                out.append(Tok("IDENT", m_life.group(0), line))
                i = m_life.end()
                continue
        # Identifiers (including raw r#ident)
        if ch == "r" and i + 1 < n and source[i + 1] == "#":
            m_rawid = _RUST_RAWID_RE.match(source, i)
            if m_rawid:
                out.append(Tok("IDENT", m_rawid.group(0), line))
                i = m_rawid.end()
                continue
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] == "_"):
                i += 1
            out.append(Tok("IDENT", source[start:i], line))
            continue
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_."):
                if source[i] == "." and i + 1 < n and source[i + 1] == ".":
                    break
                i += 1
            out.append(Tok("NUM", source[start:i], line))
            continue
        # Multi-char punctuation
        if i + 1 < n and source[i : i + 2] in ("::", "->", "=>", "==", "!=", "<=", ">=", "&&", "||", ".."):
            out.append(Tok("PUNCT", source[i : i + 2], line))
            i += 2
            continue
        out.append(Tok("PUNCT", ch, line))
        i += 1
    return out


def _rust_extract_impl_target(header_tokens: list[Tok]) -> tuple[str | None, str | None]:
    """Return (type_name, trait_name_or_none) from tokens between 'impl' and '{'."""
    i = 0
    n = len(header_tokens)
    if i < n and header_tokens[i].text == "<":
        i = _skip_balanced(header_tokens, i, "<", ">")
    # Find top-level 'for' or 'where'
    for_idx = None
    where_idx = n
    angle = 0
    paren = 0
    for k in range(i, n):
        t = header_tokens[k].text
        if t == "<":
            angle += 1
        elif t == ">" and angle > 0:
            angle -= 1
        elif t == "(":
            paren += 1
        elif t == ")" and paren > 0:
            paren -= 1
        elif angle == 0 and paren == 0:
            if t == "where":
                where_idx = k
                break
            if t == "for" and for_idx is None and not (k + 1 < n and header_tokens[k + 1].text == "<"):
                for_idx = k

    def _base_ident(seg: list[Tok]) -> str | None:
        # Take the last non-lifetime identifier before any top-level '<' or '+' trait bound
        angle_d = 0
        last_id: str | None = None
        for tok in seg:
            if tok.text == "<":
                angle_d += 1
            elif tok.text == ">" and angle_d > 0:
                angle_d -= 1
            elif angle_d == 0:
                if tok.text == "+" and last_id is not None:
                    break
                if (
                    tok.kind == "IDENT"
                    and not tok.text.startswith("'")
                    and tok.text not in ("dyn", "mut", "const")
                ):
                    last_id = tok.text
        return last_id

    if for_idx is not None:
        trait_name = _base_ident(header_tokens[i:for_idx])
        type_name = _base_ident(header_tokens[for_idx + 1 : where_idx])
        return type_name, trait_name
    return _base_ident(header_tokens[i:where_idx]), None


def _rust_collect_items(
    tokens: list[Tok],
    start: int,
    end: int,
    prefix: str,
    symbols: dict[str, list[Tok]],
    trait_symbols: dict[str, list[Tok]],
    ambiguous_traits: set[str],
    is_trait_impl: bool = False,
) -> None:
    i = start
    attr_start: int | None = None

    def _register(name: str, span: list[Tok]) -> None:
        key = f"{prefix}::{name}" if prefix else name
        dot_key = key.replace("::", ".")
        if is_trait_impl:
            for k in (key, dot_key):
                if k in trait_symbols:
                    ambiguous_traits.add(k)
                else:
                    trait_symbols[k] = span
        else:
            symbols[key] = span
            symbols[dot_key] = span

    while i < end:
        t = tokens[i].text
        # Inner attribute #![...] - does not attach to next item
        if t == "#" and i + 2 < end and tokens[i + 1].text == "!" and tokens[i + 2].text == "[":
            i = _skip_balanced(tokens, i + 2, "[", "]")
            attr_start = None
            continue
        # Outer attribute #[...] - attaches to following item
        if t == "#" and i + 1 < end and tokens[i + 1].text == "[":
            if attr_start is None:
                attr_start = i
            i = _skip_balanced(tokens, i + 1, "[", "]")
            continue

        item_start = attr_start if attr_start is not None else i
        attr_start = None

        # Skip visibility and item qualifiers
        j = i
        if j < end and tokens[j].text == "pub":
            j += 1
            if j < end and tokens[j].text == "(":
                j = _skip_balanced(tokens, j, "(", ")")
        while j < end and tokens[j].text in ("default", "unsafe", "async", "const"):
            # 'const' followed by IDENT (not 'fn', 'unsafe', or 'extern') is a const item.
            if tokens[j].text == "const" and j + 1 < end and tokens[j + 1].text not in ("fn", "unsafe", "extern"):
                break
            j += 1
        if j < end and tokens[j].text == "extern":
            j += 1
            if j < end and tokens[j].kind == "STR":
                j += 1

        if j >= end:
            break
        kw = tokens[j].text

        if kw in ("fn", "struct", "enum", "trait", "union", "type", "const", "static", "mod"):
            k = j + 1
            if kw == "static" and k < end and tokens[k].text == "mut":
                k += 1
            if k >= end or tokens[k].kind != "IDENT":
                i = j + 1
                continue
            name = tokens[k].text
            # const/static/type ALWAYS terminate with ';' at depth 0 (never stop early on '{' inside initializer).
            # fn/struct/enum/trait/union/mod terminate at ';' or '{ ... }' at depth 0 (tracking (), [], <>).
            semi_only = kw in ("const", "static", "type")
            p = k + 1
            p_depth = 0
            b_depth = 0
            c_depth = 0
            a_depth = 0
            body_open: int | None = None
            item_end = end
            while p < end:
                pt = tokens[p].text
                if pt == "(":
                    p_depth += 1
                elif pt == ")" and p_depth > 0:
                    p_depth -= 1
                elif pt == "[":
                    b_depth += 1
                elif pt == "]" and b_depth > 0:
                    b_depth -= 1
                elif semi_only:
                    if pt == "{":
                        c_depth += 1
                    elif pt == "}" and c_depth > 0:
                        c_depth -= 1
                    elif pt == ";" and p_depth == 0 and b_depth == 0 and c_depth == 0:
                        item_end = p + 1
                        break
                else:
                    if pt == "<":
                        a_depth += 1
                    elif pt == ">" and a_depth > 0:
                        a_depth -= 1
                    elif p_depth == 0 and b_depth == 0 and a_depth == 0:
                        if pt == ";":
                            item_end = p + 1
                            break
                        if pt == "{":
                            body_open = p
                            item_end = _skip_balanced(tokens, p, "{", "}")
                            break
                p += 1
            _register(name, tokens[item_start:item_end])
            if kw in ("mod", "trait") and body_open is not None and item_end > body_open + 1:
                sub_prefix = f"{prefix}::{name}" if prefix else name
                _rust_collect_items(tokens, body_open + 1, item_end - 1, sub_prefix, symbols, trait_symbols, ambiguous_traits)
            i = item_end
            continue

        if kw == "impl":
            # Scan to body '{' at (), [], <> depth 0 (skips const-generic expressions like RingBuf<{ N }>)
            p = j + 1
            p_depth = 0
            b_depth = 0
            a_depth = 0
            while p < end:
                pt = tokens[p].text
                if pt == "(":
                    p_depth += 1
                elif pt == ")" and p_depth > 0:
                    p_depth -= 1
                elif pt == "[":
                    b_depth += 1
                elif pt == "]" and b_depth > 0:
                    b_depth -= 1
                elif pt == "<":
                    a_depth += 1
                elif pt == ">" and a_depth > 0:
                    a_depth -= 1
                elif p_depth == 0 and b_depth == 0 and a_depth == 0:
                    if pt in ("{", ";"):
                        break
                p += 1
            if p < end and tokens[p].text == "{":
                block_end = _skip_balanced(tokens, p, "{", "}")
                type_name, trait_name = _rust_extract_impl_target(tokens[j + 1 : p])
                if type_name:
                    impl_prefix = f"{prefix}::{type_name}" if prefix else type_name
                    _rust_collect_items(
                        tokens,
                        p + 1,
                        block_end - 1,
                        impl_prefix,
                        symbols,
                        trait_symbols,
                        ambiguous_traits,
                        is_trait_impl=bool(trait_name),
                    )
                    if trait_name:
                        tr_prefix = f"{prefix}::{trait_name}::{type_name}" if prefix else f"{trait_name}::{type_name}"
                        _rust_collect_items(
                            tokens,
                            p + 1,
                            block_end - 1,
                            tr_prefix,
                            symbols,
                            trait_symbols,
                            ambiguous_traits,
                            is_trait_impl=False,
                        )
                i = block_end
                continue

        # Skip unrecognized top-level statement (e.g. use ..., macro!{...})
        p = i
        while p < end:
            pt = tokens[p].text
            if pt == "{":
                p = _skip_balanced(tokens, p, "{", "}")
                break
            if pt == ";":
                p += 1
                break
            p += 1
        i = max(p, i + 1)


def _extract_rust_symbol_table(source: str) -> tuple[dict[str, str], set[str]]:
    clean = source.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    tokens = _tokenize_rust(clean)
    symbols: dict[str, list[Tok]] = {}
    trait_symbols: dict[str, list[Tok]] = {}
    ambiguous_traits: set[str] = set()
    _rust_collect_items(tokens, 0, len(tokens), "", symbols, trait_symbols, ambiguous_traits)
    merged: dict[str, list[Tok]] = {}
    for k, v in trait_symbols.items():
        if k not in ambiguous_traits:
            merged[k] = v
    merged.update(symbols)  # inherent impl takes precedence over trait impl on plain Type::method
    unresolved_ambiguous = ambiguous_traits - set(symbols.keys())
    return {k: _hash_tokens(v) for k, v in merged.items()}, unresolved_ambiguous


def extract_rust_symbols(source: str) -> dict[str, str]:
    table, _ = _extract_rust_symbol_table(source)
    return table


# ---------------------------------------------------------------------------
# TypeScript / JavaScript lexer & symbol extractor
# ---------------------------------------------------------------------------

_REGEX_PREV = {
    "", "(", "[", "{", ",", ":", ";", "!", "?", "=", "=>", "&&", "||", "??",
    "+", "-", "*", "%", "&", "|", "^", "~", "<", ">", "==", "===", "!=", "!==",
    "return", "case", "throw", "in", "of", "typeof", "void", "delete", "await", "yield",
}


def _tokenize_ts_js(source: str) -> list[Tok]:
    out: list[Tok] = []
    n = len(source)
    i = 0
    line = 1
    template_brace_stack: list[int] = []
    brace_depth = 0

    def _scan_template_tail(start_idx: int, cur_line: int) -> tuple[int, int, bool]:
        """Scan inside `...` until unescaped ` or ${. Returns (new_idx, new_line, entered_interp)."""
        k = start_idx
        while k < n:
            c = source[k]
            if c == "\\" and k + 1 < n:
                if source[k + 1] == "\n":
                    cur_line += 1
                k += 2
                continue
            if c == "`":
                return k + 1, cur_line, False
            if c == "$" and k + 1 < n and source[k + 1] == "{":
                return k + 2, cur_line, True
            if c == "\n":
                cur_line += 1
            k += 1
        return n, cur_line, False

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
        # Regex literal heuristic when '/' follows expression-start token
        if ch == "/" and (not out or out[-1].text in _REGEX_PREV):
            start = i
            start_line = line
            i += 1
            in_class = False
            while i < n and source[i] != "\n":
                c = source[i]
                if c == "\\" and i + 1 < n:
                    i += 2
                    continue
                if c == "[":
                    in_class = True
                elif c == "]":
                    in_class = False
                elif c == "/" and not in_class:
                    i += 1
                    while i < n and source[i].isalpha():
                        i += 1
                    break
                i += 1
            out.append(Tok("STR", source[start:i], start_line))
            continue
        if ch in ("'", '"'):
            quote = ch
            start = i
            start_line = line
            i += 1
            while i < n and source[i] != quote:
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if source[i] == "\n":
                    line += 1
                i += 1
            if i < n:
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        if ch == "`":
            start = i
            start_line = line
            new_i, new_line, entered = _scan_template_tail(i + 1, line)
            out.append(Tok("STR", source[start:new_i], start_line, new_line))
            i, line = new_i, new_line
            if entered:
                brace_depth += 1
                template_brace_stack.append(brace_depth)
            continue
        if ch == "{":
            brace_depth += 1
            out.append(Tok("PUNCT", "{", line))
            i += 1
            continue
        if ch == "}":
            if template_brace_stack and brace_depth == template_brace_stack[-1]:
                template_brace_stack.pop()
                brace_depth -= 1
                start = i
                start_line = line
                new_i, new_line, entered = _scan_template_tail(i + 1, line)
                out.append(Tok("STR", source[start:new_i], start_line, new_line))
                i, line = new_i, new_line
                if entered:
                    brace_depth += 1
                    template_brace_stack.append(brace_depth)
                continue
            brace_depth = max(0, brace_depth - 1)
            out.append(Tok("PUNCT", "}", line))
            i += 1
            continue
        if ch.isalpha() or ch in "_$":
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_$"):
                i += 1
            out.append(Tok("IDENT", source[start:i], line))
            continue
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_."):
                i += 1
            out.append(Tok("NUM", source[start:i], line))
            continue
        if i + 2 < n and source[i : i + 3] in ("===", "!==", "..."):
            out.append(Tok("PUNCT", source[i : i + 3], line))
            i += 3
            continue
        if i + 1 < n and source[i : i + 2] in ("++", "--", "=>", "==", "!=", "<=", ">=", "&&", "||", "??", "?."):
            out.append(Tok("PUNCT", source[i : i + 2], line))
            i += 2
            continue
        out.append(Tok("PUNCT", ch, line))
        i += 1
    return out


_TS_PREV_CONT = frozenset({
    "=", ":", ",", "+", "-", "*", "/", "%", "|", "&", "&&", "||", "??", "=>", "?", ".",
    "==", "===", "!=", "!==", "<", ">", "<=", ">=", "as", "satisfies", "in", "instanceof",
})
_TS_NEXT_CONT = frozenset({
    ".", "?", "&&", "||", "??", "+", "-", "*", "/", "%", "|", "&", "=>",
    "==", "===", "!=", "!==", "<", ">", "<=", ">=", "=", "as", "satisfies", "in", "instanceof",
})
_TS_TYPE_OBJ_PREV = frozenset({
    ":", "|", "&", "=>", "?", "is", "asserts", "readonly", "keyof", "typeof", "extends", "infer", ",",
})
_TS_DECL_STARS = frozenset({
    "export", "default", "declare", "abstract", "async", "function", "class",
    "interface", "type", "enum", "const", "let", "var",
    "public", "private", "protected", "static", "override", "readonly",
})


def _ts_find_body_or_semi(tokens: list[Tok], idx: int, end: int) -> int:
    """Starting right after a TS/JS parameter list ')', locate the body '{' or ';' skipping return types."""
    k = idx
    if k < end and tokens[k].text == ":":
        k += 1
        prev_text = ":"
        while k < end:
            t = tokens[k].text
            if t == ";":
                return k
            if t == "(":
                k = _skip_balanced(tokens, k, "(", ")")
                prev_text = ")"
                continue
            if t == "[":
                k = _skip_balanced(tokens, k, "[", "]")
                prev_text = "]"
                continue
            if t == "<":
                k = _skip_balanced(tokens, k, "<", ">")
                prev_text = ">"
                continue
            if t == "{":
                if prev_text in _TS_TYPE_OBJ_PREV:
                    k = _skip_balanced(tokens, k, "{", "}")
                    prev_text = "}"
                    continue
                return k
            if (
                k > idx + 1
                and tokens[k].line > tokens[k - 1].end_line
                and t in _TS_DECL_STARS
                and prev_text not in _TS_TYPE_OBJ_PREV
            ):
                return k
            prev_text = t
            k += 1
        return k

    while k < end and tokens[k].text not in ("{", ";"):
        if tokens[k].text == "(":
            k = _skip_balanced(tokens, k, "(", ")")
        elif tokens[k].text == "<":
            k = _skip_balanced(tokens, k, "<", ">")
        elif tokens[k].text == "[":
            k = _skip_balanced(tokens, k, "[", "]")
        else:
            k += 1
    return k


def _ts_scan_statement_end(tokens: list[Tok], start: int, end: int) -> int:
    """Scan a TS/JS statement (var decl, type alias, class field) handling braces and ASI."""
    p = start
    p_d = 0
    b_d = 0
    c_d = 0
    while p < end:
        t = tokens[p].text
        if t == "(":
            p_d += 1
        elif t == ")" and p_d > 0:
            p_d -= 1
        elif t == "[":
            b_d += 1
        elif t == "]" and b_d > 0:
            b_d -= 1
        elif t == "{":
            c_d += 1
        elif t == "}" and c_d > 0:
            c_d -= 1
            if p_d == 0 and b_d == 0 and c_d == 0:
                # Could be end of arrow function / object literal
                if p + 1 < end and tokens[p + 1].text == ";":
                    return p + 2
                if (
                    p + 1 < end
                    and tokens[p + 1].line > tokens[p].end_line
                    and tokens[p + 1].text not in (_TS_NEXT_CONT | {",", ")", "]"})
                ):
                    return p + 1
        elif p_d == 0 and b_d == 0 and c_d == 0:
            if t == ";":
                return p + 1
            if p > start and tokens[p].line > tokens[p - 1].end_line:
                prev = tokens[p - 1].text
                if prev not in _TS_PREV_CONT and t not in _TS_NEXT_CONT:
                    return p
        p += 1
    return end


def _ts_extract_class_members(tokens: list[Tok], start: int, end: int, class_name: str, symbols: dict[str, list[Tok]]) -> None:
    i = start
    while i < end:
        if tokens[i].text == ";":
            i += 1
            continue
        m_start = i
        j = i
        while j < end and tokens[j].text in ("public", "private", "protected", "readonly", "static", "abstract", "override", "async", "get", "set", "declare"):
            j += 1
        if j >= end or tokens[j].kind != "IDENT":
            i = j + 1
            continue
        name = tokens[j].text
        k = j + 1
        if k < end and tokens[k].text == "?":
            k += 1
        if k < end and tokens[k].text == "<":
            k = _skip_balanced(tokens, k, "<", ">")
        if k < end and tokens[k].text == "(":
            k = _skip_balanced(tokens, k, "(", ")")
            k = _ts_find_body_or_semi(tokens, k, end)
            if k < end and tokens[k].text == "{":
                m_end = _skip_balanced(tokens, k, "{", "}")
            elif k < end and tokens[k].text == ";":
                m_end = k + 1
            else:
                m_end = k
        else:
            m_end = _ts_scan_statement_end(tokens, k, end)
        symbols[f"{class_name}.{name}"] = tokens[m_start:m_end]
        i = max(m_end, i + 1)


def extract_ts_js_symbols(source: str) -> dict[str, str]:
    tokens = _tokenize_ts_js(source.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n"))
    symbols: dict[str, list[Tok]] = {}
    i = 0
    n = len(tokens)
    while i < n:
        if tokens[i].text == ";":
            i += 1
            continue
        decl_start = i
        j = i
        while j < n and tokens[j].text in ("export", "default", "declare", "abstract", "async"):
            j += 1
        if j >= n:
            break
        kw = tokens[j].text

        # export const enum Foo { ... }
        if kw == "const" and j + 1 < n and tokens[j + 1].text == "enum":
            j += 1
            kw = "enum"

        if kw == "function":
            k = j + 1
            if k < n and tokens[k].text == "*":
                k += 1
            if k < n and tokens[k].kind == "IDENT":
                name = tokens[k].text
                p = k + 1
                if p < n and tokens[p].text == "<":
                    p = _skip_balanced(tokens, p, "<", ">")
                if p < n and tokens[p].text == "(":
                    p = _skip_balanced(tokens, p, "(", ")")
                p = _ts_find_body_or_semi(tokens, p, n)
                if p < n and tokens[p].text == "{":
                    end_idx = _skip_balanced(tokens, p, "{", "}")
                elif p < n and tokens[p].text == ";":
                    end_idx = p + 1
                else:
                    end_idx = p
                symbols[name] = tokens[decl_start:end_idx]
                i = max(end_idx, i + 1)
                continue

        if kw in ("class", "interface", "enum"):
            k = j + 1
            if k < n and tokens[k].kind == "IDENT":
                name = tokens[k].text
                p = k + 1
                while p < n and tokens[p].text != "{":
                    if tokens[p].text == "<":
                        p = _skip_balanced(tokens, p, "<", ">")
                    elif tokens[p].text == "(":
                        p = _skip_balanced(tokens, p, "(", ")")
                    elif tokens[p].text == "[":
                        p = _skip_balanced(tokens, p, "[", "]")
                    else:
                        p += 1
                if p < n and tokens[p].text == "{":
                    end_idx = _skip_balanced(tokens, p, "{", "}")
                    symbols[name] = tokens[decl_start:end_idx]
                    if kw == "class":
                        _ts_extract_class_members(tokens, p + 1, end_idx - 1, name, symbols)
                    i = end_idx
                    continue

        if kw in ("const", "let", "var", "type"):
            k = j + 1
            if k < n and tokens[k].kind == "IDENT":
                name = tokens[k].text
                end_idx = _ts_scan_statement_end(tokens, k + 1, n)
                symbols[name] = tokens[decl_start:end_idx]
                i = max(end_idx, i + 1)
                continue

        # Skip unrecognized statement
        if tokens[i].text == "{":
            i = _skip_balanced(tokens, i, "{", "}")
        else:
            i += 1
    return {k: _hash_tokens(v) for k, v in symbols.items()}


# ---------------------------------------------------------------------------
# Go & Dart lightweight token extractors
# ---------------------------------------------------------------------------

def _tokenize_c_like(
    source: str,
    backtick_raw: bool = False,
    triple_quotes: bool = False,
    dart_raw: bool = False,
) -> list[Tok]:
    out: list[Tok] = []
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
        if backtick_raw and ch == "`":
            start = i
            start_line = line
            i += 1
            while i < n and source[i] != "`":
                if source[i] == "\n":
                    line += 1
                i += 1
            if i < n:
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        # Dart raw strings: r"""...""", r'''...''', r"...", r'...' (no backslash escaping)
        if dart_raw and ch == "r" and i + 1 < n and source[i + 1] in ('"', "'"):
            start = i
            start_line = line
            if source[i + 1 : i + 4] in ('"""', "'''"):
                q3 = source[i + 1 : i + 4]
                i += 4
                pos = source.find(q3, i)
                end = n if pos == -1 else pos + 3
                line += source[start:end].count("\n")
                out.append(Tok("STR", source[start:end], start_line, line))
                i = end
                continue
            q = source[i + 1]
            i += 2
            while i < n and source[i] != q:
                if source[i] == "\n":
                    line += 1
                i += 1
            if i < n:
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        if triple_quotes and source[i : i + 3] in ('"""', "'''"):
            q3 = source[i : i + 3]
            start = i
            start_line = line
            i += 3
            while i < n:
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if source[i : i + 3] == q3:
                    i += 3
                    break
                if source[i] == "\n":
                    line += 1
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        if ch in ('"', "'"):
            q = ch
            start = i
            start_line = line
            i += 1
            while i < n and source[i] != q:
                if source[i] == "\\" and i + 1 < n:
                    if source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if source[i] == "\n":
                    line += 1
                i += 1
            if i < n:
                i += 1
            out.append(Tok("STR", source[start:i], start_line, line))
            continue
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] == "_"):
                i += 1
            out.append(Tok("IDENT", source[start:i], line))
            continue
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (source[i].isalnum() or source[i] in "_."):
                i += 1
            out.append(Tok("NUM", source[start:i], line))
            continue
        out.append(Tok("PUNCT", ch, line))
        i += 1
    return out


_GO_CONT_PREV = frozenset({"|", "&", "+", "-", "*", "/", "%", "^", ",", "=", "(", "[", "{", ":"})


def extract_go_symbols(source: str) -> dict[str, str]:
    tokens = _tokenize_c_like(source.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n"), backtick_raw=True)
    symbols: dict[str, list[Tok]] = {}
    i = 0
    n = len(tokens)
    while i < n:
        kw = tokens[i].text
        if kw == "func":
            j = i + 1
            recv_type: str | None = None
            if j < n and tokens[j].text == "(":
                recv_end = _skip_balanced(tokens, j, "(", ")")
                r_idx = j + 1
                while r_idx < recv_end - 1:
                    if tokens[r_idx].text == "[":
                        r_idx = _skip_balanced(tokens, r_idx, "[", "]")
                        continue
                    if tokens[r_idx].kind == "IDENT":
                        recv_type = tokens[r_idx].text
                    r_idx += 1
                j = recv_end
            if j < n and tokens[j].kind == "IDENT":
                name = f"{recv_type}.{tokens[j].text}" if recv_type else tokens[j].text
                p = j + 1
                prev_text = tokens[j].text
                while p < n:
                    pt = tokens[p].text
                    if pt == "(":
                        p = _skip_balanced(tokens, p, "(", ")")
                        prev_text = ")"
                    elif pt == "[":
                        p = _skip_balanced(tokens, p, "[", "]")
                        prev_text = "]"
                    elif pt == "{":
                        if prev_text in ("struct", "interface"):
                            p = _skip_balanced(tokens, p, "{", "}")
                            prev_text = "}"
                            continue
                        break
                    else:
                        prev_text = pt
                        p += 1
                if p < n and tokens[p].text == "{":
                    end_idx = _skip_balanced(tokens, p, "{", "}")
                    symbols[name] = tokens[i:end_idx]
                    i = end_idx
                    continue
        if kw in ("const", "var", "type"):
            j = i + 1
            if j < n and tokens[j].text == "(":
                group_end = _skip_balanced(tokens, j, "(", ")")
                group_tokens = tokens[i:group_end]
                # Register every declared LHS name in the group with the full group span (iota-safe)
                k = j + 1
                at_spec_start = True
                p_d = 0
                b_d = 0
                c_d = 0
                while k < group_end - 1:
                    tk = tokens[k]
                    if p_d == 0 and b_d == 0 and c_d == 0 and at_spec_start:
                        if tk.text == ";":
                            k += 1
                            continue
                        if tk.kind == "IDENT":
                            while k < group_end - 1 and tokens[k].kind == "IDENT":
                                if tokens[k].text != "_":
                                    symbols[tokens[k].text] = group_tokens
                                if k + 1 < group_end - 1 and tokens[k + 1].text == ",":
                                    k += 2
                                else:
                                    k += 1
                                    break
                            at_spec_start = False
                            if k < group_end - 1 and tokens[k].line > tokens[k - 1].end_line and tokens[k - 1].text not in _GO_CONT_PREV:
                                at_spec_start = True
                            continue
                        at_spec_start = False
                    t = tk.text
                    if t == "(":
                        p_d += 1
                    elif t == ")" and p_d > 0:
                        p_d -= 1
                    elif t == "[":
                        b_d += 1
                    elif t == "]" and b_d > 0:
                        b_d -= 1
                    elif t == "{":
                        c_d += 1
                    elif t == "}" and c_d > 0:
                        c_d -= 1
                    elif t == ";" and p_d == 0 and b_d == 0 and c_d == 0:
                        at_spec_start = True
                    k += 1
                    if (
                        k < group_end - 1
                        and p_d == 0
                        and b_d == 0
                        and c_d == 0
                        and tokens[k].line > tokens[k - 1].end_line
                        and tokens[k - 1].text not in _GO_CONT_PREV
                    ):
                        at_spec_start = True
                i = group_end
                continue
            if j < n and tokens[j].kind == "IDENT":
                name = tokens[j].text
                end_idx = _ts_scan_statement_end(tokens, j + 1, n)
                symbols[name] = tokens[i:end_idx]
                i = max(end_idx, i + 1)
                continue
        i += 1
    return {k: _hash_tokens(v) for k, v in symbols.items()}


def _dart_skip_type(tokens: list[Tok], idx: int, end: int) -> int:
    """Advance past a Dart type expression like Future<Map<String, int>>?."""
    if idx >= end or tokens[idx].kind != "IDENT":
        return idx
    j = idx + 1
    while j < end and tokens[j].text == "." and j + 1 < end and tokens[j + 1].kind == "IDENT":
        j += 2
    if j < end and tokens[j].text == "<":
        j = _skip_balanced(tokens, j, "<", ">")
    if j < end and tokens[j].text == "?":
        j += 1
    return j


def _dart_extract_class_members(tokens: list[Tok], start: int, end: int, class_name: str, symbols: dict[str, list[Tok]]) -> None:
    i = start
    while i < end:
        if tokens[i].text == ";":
            i += 1
            continue
        m_start = i
        # Skip annotations like @override or @meta.protected(...)
        j = i
        while j < end and tokens[j].text == "@":
            j += 1
            if j < end and tokens[j].kind == "IDENT":
                j += 1
                while j + 1 < end and tokens[j].text == "." and tokens[j + 1].kind == "IDENT":
                    j += 2
            if j < end and tokens[j].text == "(":
                j = _skip_balanced(tokens, j, "(", ")")
        while j < end and tokens[j].text in ("static", "const", "final", "late", "external", "factory", "covariant", "abstract"):
            j += 1
        if j >= end:
            break
        # Check if next is a type followed by a member name (or getter/setter)
        after_first = _dart_skip_type(tokens, j, end)
        if after_first < end and tokens[after_first].text in ("get", "set") and after_first + 1 < end and tokens[after_first + 1].kind == "IDENT":
            name_idx = after_first + 1
        elif tokens[j].text in ("get", "set") and j + 1 < end and tokens[j + 1].kind == "IDENT":
            name_idx = j + 1
        elif after_first < end and tokens[after_first].kind == "IDENT":
            name_idx = after_first
        elif tokens[j].kind == "IDENT":
            name_idx = j
        else:
            i = j + 1
            continue

        name = tokens[name_idx].text
        k = name_idx + 1
        if k < end and tokens[k].text == "<":
            k = _skip_balanced(tokens, k, "<", ">")
        if k < end and tokens[k].text == "(":
            k = _skip_balanced(tokens, k, "(", ")")
            while k < end and tokens[k].text in ("async", "sync", "*"):
                k += 1
            if k < end and tokens[k].text == "{":
                m_end = _skip_balanced(tokens, k, "{", "}")
            elif k < end and tokens[k].text == "=" and k + 1 < end and tokens[k + 1].text == ">":
                m_end = _ts_scan_statement_end(tokens, k + 2, end)
            elif k < end and tokens[k].text == ";":
                m_end = k + 1
            else:
                m_end = _ts_scan_statement_end(tokens, k, end)
        elif k < end and tokens[k].text == "{":
            m_end = _skip_balanced(tokens, k, "{", "}")
        elif k < end and tokens[k].text == "=" and k + 1 < end and tokens[k + 1].text == ">":
            m_end = _ts_scan_statement_end(tokens, k + 2, end)
        else:
            m_end = _ts_scan_statement_end(tokens, k, end)
        symbols[f"{class_name}.{name}"] = tokens[m_start:m_end]
        i = max(m_end, i + 1)


_DART_CLASS_MODS = frozenset({"abstract", "base", "interface", "final", "sealed", "mixin"})


def extract_dart_symbols(source: str) -> dict[str, str]:
    tokens = _tokenize_c_like(
        source.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n"),
        triple_quotes=True,
        dart_raw=True,
    )
    symbols: dict[str, list[Tok]] = {}
    i = 0
    n = len(tokens)
    while i < n:
        decl_start = i
        j = i
        # Collect leading Dart class/mixin/enum modifiers so changing sealed->class triggers drift
        while j < n and tokens[j].text in _DART_CLASS_MODS:
            # 'mixin' followed by IDENT (not 'class') is a mixin declaration itself
            if tokens[j].text == "mixin" and (j + 1 >= n or tokens[j + 1].text != "class"):
                break
            # 'final' followed by something other than class/mixin/enum/interface/base/sealed is a final var
            if tokens[j].text == "final" and (j + 1 >= n or tokens[j + 1].text not in ("class", "mixin", "enum")):
                break
            j += 1
        kw = tokens[j].text if j < n else ""
        if kw in ("class", "enum", "mixin"):
            k = j + 1
            if k < n and tokens[k].kind == "IDENT":
                name = tokens[k].text
                p = k + 1
                while p < n and tokens[p].text != "{":
                    if tokens[p].text == "<":
                        p = _skip_balanced(tokens, p, "<", ">")
                    else:
                        p += 1
                if p < n and tokens[p].text == "{":
                    end_idx = _skip_balanced(tokens, p, "{", "}")
                    symbols[name] = tokens[decl_start:end_idx]
                    if kw in ("class", "mixin"):
                        _dart_extract_class_members(tokens, p + 1, end_idx - 1, name, symbols)
                    i = end_idx
                    continue
        kw = tokens[i].text
        if kw in ("const", "final"):
            j = i + 1
            after_t = _dart_skip_type(tokens, j, n)
            if after_t < n and tokens[after_t].kind == "IDENT":
                j = after_t
            if j < n and tokens[j].kind == "IDENT":
                name = tokens[j].text
                end_idx = _ts_scan_statement_end(tokens, j + 1, n)
                symbols[name] = tokens[i:end_idx]
                i = max(end_idx, i + 1)
                continue
        # Top-level function: [ReturnType<...>] name(...) { ... } | => ...;
        if tokens[i].kind == "IDENT" and kw not in ("import", "export", "part", "library", "typedef"):
            cand_indices = [i]
            after_t = _dart_skip_type(tokens, i, n)
            if after_t > i and after_t < n and tokens[after_t].kind == "IDENT":
                cand_indices.append(after_t)
            matched = False
            for idx_name in cand_indices:
                k = idx_name + 1
                if k < n and tokens[k].text == "<":
                    k = _skip_balanced(tokens, k, "<", ">")
                if k < n and tokens[k].text == "(":
                    name = tokens[idx_name].text
                    p = _skip_balanced(tokens, k, "(", ")")
                    while p < n and tokens[p].text in ("async", "sync", "*"):
                        p += 1
                    if p < n and tokens[p].text == "{":
                        end_idx = _skip_balanced(tokens, p, "{", "}")
                        symbols[name] = tokens[i:end_idx]
                        i = end_idx
                        matched = True
                        break
                    if p < n and tokens[p].text == "=" and p + 1 < n and tokens[p + 1].text == ">":
                        end_idx = _ts_scan_statement_end(tokens, p + 2, n)
                        symbols[name] = tokens[i:end_idx]
                        i = end_idx
                        matched = True
                        break
            if matched:
                continue
        i += 1
    return {k: _hash_tokens(v) for k, v in symbols.items()}


# ---------------------------------------------------------------------------
# Manifest loading, validation, and drift checking
# ---------------------------------------------------------------------------

def load_json_no_dupes(path: Path) -> tuple[Any, list[str]]:
    dupes: list[str] = []

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in items:
            if k in out:
                dupes.append(k)
            out[k] = v
        return out

    data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=pairs)
    return data, dupes


def _is_safe_rel_path(root: Path, rel: str) -> bool:
    if not isinstance(rel, str) or not rel.strip():
        return False
    # Reject NUL bytes, Windows drive letters, UNC paths, leading slashes, backslashes, or '..'
    if "\x00" in rel or "\\" in rel or rel.startswith("/") or re.match(r"^[A-Za-z]:", rel):
        return False
    p = Path(rel)
    if p.is_absolute() or ".." in p.parts:
        return False
    try:
        resolved = (root / p).resolve()
        return resolved.is_relative_to(root.resolve())
    except (OSError, ValueError):
        return False


def _exists_exact_rel_file(root: Path, rel: str, dir_cache: dict[Path, set[str]]) -> bool:
    """Return True iff `root / rel` exists as a file with exact case-sensitive component names."""
    raw_parts = rel.split("/")
    if not raw_parts or raw_parts[-1] in ("", "."):
        return False
    parts = [p for p in raw_parts if p and p != "."]
    if not parts:
        return False
    cur = root
    for idx, part in enumerate(parts):
        entries = dir_cache.get(cur)
        if entries is None:
            try:
                entries = set(os.listdir(cur))
            except OSError:
                entries = set()
            dir_cache[cur] = entries
        if part not in entries:
            return False
        cur = cur / part
        if idx < len(parts) - 1 and not cur.is_dir():
            return False
    return cur.is_file()


def _compute_file_symbol_fingerprint(
    rel: str,
    full_path: Path,
    symbol: str,
    cache: dict[str, dict[str, str] | str],
) -> tuple[str | None, str | None]:
    """Return (sha256_or_none, parse_error_or_none)."""
    ext = full_path.suffix.lower()
    if ext == ".py":
        source = cache.get(rel)
        if not isinstance(source, str):
            source = full_path.read_text(encoding="utf-8-sig")
            cache[rel] = source
        try:
            return extract_python_fingerprint(rel, source, symbol), None
        except SyntaxError as exc:
            return None, f"Python syntax error in {rel}: {exc}"

    if ext == ".rs":
        sym_map = cache.get(rel)
        if not isinstance(sym_map, dict):
            source = full_path.read_text(encoding="utf-8-sig")
            table, ambiguous = _extract_rust_symbol_table(source)
            sym_map = dict(table)
            for amb in ambiguous:
                sym_map[amb] = _AMBIGUOUS_SENTINEL
            cache[rel] = sym_map
        val = sym_map.get(symbol)
        if val == _AMBIGUOUS_SENTINEL:
            return None, f"{rel}::{symbol}: ambiguous across multiple trait impls; qualify as Trait::{symbol}"
        return val, None

    extractors = {
        ".ts": extract_ts_js_symbols,
        ".tsx": extract_ts_js_symbols,
        ".js": extract_ts_js_symbols,
        ".jsx": extract_ts_js_symbols,
        ".mjs": extract_ts_js_symbols,
        ".cjs": extract_ts_js_symbols,
        ".go": extract_go_symbols,
        ".dart": extract_dart_symbols,
    }
    extractor = extractors.get(ext)
    if extractor is None:
        return None, f"unsupported source file extension for drift tracking: {rel}"

    sym_map = cache.get(rel)
    if not isinstance(sym_map, dict):
        source = full_path.read_text(encoding="utf-8-sig")
        sym_map = extractor(source)
        cache[rel] = sym_map
    return sym_map.get(symbol), None


def check_drift(
    root: Path,
    manifest_path: Path,
    *,
    model_dir: Path | None = None,
    update: bool = False,
    model_exts: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    root = root.resolve()
    manifest_path = manifest_path.resolve()
    effective_model_dir = (model_dir or manifest_path.parent).resolve()

    structural: list[DriftProblem] = []
    stale: list[DriftProblem] = []

    if not root.is_dir():
        return {
            "status": "FAIL",
            "checked_symbols": 0,
            "updated": False,
            "problems": [DriftProblem("AUDIT-E-DRIFT-PATH", f"repository root directory not found: {root}").to_dict()],
        }

    if not manifest_path.is_file():
        return {
            "status": "FAIL",
            "checked_symbols": 0,
            "updated": False,
            "problems": [DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"manifest not found: {manifest_path}").to_dict()],
        }

    try:
        manifest, dupes = load_json_no_dupes(manifest_path)
    except json.JSONDecodeError as exc:
        return {
            "status": "FAIL",
            "checked_symbols": 0,
            "updated": False,
            "problems": [DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"invalid JSON in {manifest_path.name}: {exc}").to_dict()],
        }

    for dup in dupes:
        structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{manifest_path.name}: duplicate JSON key {dup!r}"))

    if not isinstance(manifest, dict):
        structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{manifest_path.name}: root must be a JSON object"))
        return {"status": "FAIL", "checked_symbols": 0, "updated": False, "problems": [p.to_dict() for p in structural]}

    extra_root_keys = set(manifest.keys()) - {"files", "model_extensions", "unmodelled_helpers"}
    if extra_root_keys:
        structural.append(
            DriftProblem(
                "AUDIT-E-DRIFT-MANIFEST",
                f"{manifest_path.name}: unexpected top-level keys {sorted(extra_root_keys)}",
            )
        )

    exts = model_exts
    if exts is None:
        raw_exts = manifest.get("model_extensions")
        if raw_exts is not None:
            if (
                not isinstance(raw_exts, list)
                or not raw_exts
                or not all(isinstance(e, str) and _VALID_MODEL_EXT_RE.fullmatch(e) for e in raw_exts)
            ):
                structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", "model_extensions must be a non-empty list of '.ext' strings"))
                exts = DEFAULT_MODEL_EXTS
            else:
                exts = tuple(e.lower() for e in raw_exts)
        else:
            exts = DEFAULT_MODEL_EXTS

    ext_re_part = "|".join(re.escape(e.lstrip(".")) for e in exts)
    model_name_re = re.compile(rf"^[A-Za-z0-9_][A-Za-z0-9_.-]*\.({ext_re_part})$", re.IGNORECASE)

    files = manifest.get("files")
    if not isinstance(files, dict) or not files:
        structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{manifest_path.name}: 'files' must be a non-empty object"))
        return {"status": "FAIL", "checked_symbols": 0, "updated": False, "problems": [p.to_dict() for p in structural]}

    model_dir_exists = effective_model_dir.is_dir()
    model_dir_files: set[str] = (
        {p.name for p in effective_model_dir.iterdir() if p.is_file()}
        if model_dir_exists
        else set()
    )

    helpers_raw = manifest.get("unmodelled_helpers", {})
    helpers: dict[str, str] = {}
    if helpers_raw is not None:
        if not isinstance(helpers_raw, dict):
            structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", "unmodelled_helpers must be an object mapping model filename -> reason"))
        else:
            for h_name, reason in helpers_raw.items():
                if not isinstance(h_name, str) or not model_name_re.fullmatch(h_name):
                    structural.append(DriftProblem("AUDIT-E-DRIFT-MODEL", f"unmodelled_helpers entry {h_name!r} is not a bare model filename"))
                elif not isinstance(reason, str) or not reason.strip():
                    structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"unmodelled_helpers[{h_name!r}] must have a non-empty reason"))
                elif h_name not in model_dir_files:
                    structural.append(DriftProblem("AUDIT-E-DRIFT-MODEL", f"unmodelled_helpers names missing model {h_name!r}"))
                else:
                    helpers[h_name] = reason

    used_models: set[str] = set()
    cache: dict[str, dict[str, str] | str] = {}
    dir_cache: dict[Path, set[str]] = {}
    pending_updates: list[tuple[str, str, str]] = []
    checked_symbols = 0

    for rel, sym_entries in files.items():
        if not _is_safe_rel_path(root, rel):
            structural.append(DriftProblem("AUDIT-E-DRIFT-PATH", f"unsafe or out-of-repo source path: {rel!r}", file=str(rel)))
            continue
        if not _exists_exact_rel_file(root, rel, dir_cache):
            structural.append(DriftProblem("AUDIT-E-DRIFT-SYMBOL", f"listed source file does not exist: {rel}", file=rel))
            continue
        full_path = (root / rel).resolve()
        if not isinstance(sym_entries, dict) or not sym_entries:
            structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{rel}: symbol table must be a non-empty object", file=rel))
            continue

        for sym, entry in sym_entries.items():
            checked_symbols += 1
            if not isinstance(entry, dict):
                structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{rel}::{sym}: entry must be an object", file=rel, symbol=sym))
                continue
            extra_keys = set(entry.keys()) - {"models", "sha256"}
            if extra_keys:
                structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{rel}::{sym}: unexpected keys {sorted(extra_keys)}", file=rel, symbol=sym))
                continue
            models = entry.get("models")
            if not isinstance(models, list) or not models:
                structural.append(DriftProblem("AUDIT-E-DRIFT-MODEL", f"{rel}::{sym}: entry names no model", file=rel, symbol=sym))
                continue
            bad_model = False
            for m in models:
                if not isinstance(m, str) or not model_name_re.fullmatch(m):
                    structural.append(DriftProblem("AUDIT-E-DRIFT-MODEL", f"{rel}::{sym}: invalid bare model name {m!r}", file=rel, symbol=sym))
                    bad_model = True
                elif m not in model_dir_files:
                    structural.append(DriftProblem("AUDIT-E-DRIFT-MODEL", f"{rel}::{sym}: named model does not exist: {m}", file=rel, symbol=sym))
                    bad_model = True
                else:
                    used_models.add(m)
            if len(set(models)) != len(models):
                structural.append(DriftProblem("AUDIT-E-DRIFT-MODEL", f"{rel}::{sym}: names a model twice", file=rel, symbol=sym))
                bad_model = True
            if bad_model:
                continue

            recorded = entry.get("sha256")
            if not isinstance(recorded, str) or (not update and not _HEX64.fullmatch(recorded)):
                structural.append(DriftProblem("AUDIT-E-DRIFT-MANIFEST", f"{rel}::{sym}: sha256 must be a 64-char lowercase hex string", file=rel, symbol=sym))
                continue

            actual, parse_err = _compute_file_symbol_fingerprint(rel, full_path, sym, cache)
            if parse_err is not None:
                structural.append(DriftProblem("AUDIT-E-DRIFT-SYMBOL", parse_err, file=rel, symbol=sym))
                continue
            if actual is None:
                structural.append(DriftProblem("AUDIT-E-DRIFT-SYMBOL", f"{rel}::{sym}: symbol not found in source file", file=rel, symbol=sym))
                continue
            if actual != recorded:
                stale.append(
                    DriftProblem(
                        "AUDIT-E-DRIFT-STALE",
                        f"{rel}::{sym} changed (models: {', '.join(models)}); review models then run --update",
                        file=rel,
                        symbol=sym,
                        models=tuple(models),
                    )
                )
                pending_updates.append((rel, sym, actual))

    # Bidirectional completeness: every model file in model_dir must be referenced or justified
    if not model_dir_exists:
        structural.append(
            DriftProblem(
                "AUDIT-E-DRIFT-MODEL",
                f"model directory does not exist: {effective_model_dir}",
            )
        )
    else:
        on_disk = sorted(name for name in model_dir_files if Path(name).suffix.lower() in exts)
        for name in on_disk:
            if name in used_models and name in helpers:
                structural.append(
                    DriftProblem(
                        "AUDIT-E-DRIFT-MODEL",
                        f"model {name} is listed in both unmodelled_helpers and files; remove from unmodelled_helpers",
                    )
                )
            elif name not in used_models and name not in helpers:
                structural.append(
                    DriftProblem(
                        "AUDIT-E-DRIFT-ORPHAN",
                        f"model {name} in {effective_model_dir.name}/ is not referenced by any entry in {manifest_path.name}",
                    )
                )

    if structural:
        # --update writes nothing while structural errors 2..6 exist
        all_probs = [p.to_dict() for p in (*structural, *stale)]
        return {
            "status": "FAIL",
            "checked_symbols": checked_symbols,
            "updated": False,
            "problems": all_probs,
        }

    if stale and update:
        for rel, sym, actual in pending_updates:
            manifest["files"][rel][sym]["sha256"] = actual
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
        return {
            "status": "PASS",
            "checked_symbols": checked_symbols,
            "updated": True,
            "updated_symbols": len(pending_updates),
            "problems": [],
        }

    if stale:
        return {
            "status": "FAIL",
            "checked_symbols": checked_symbols,
            "updated": False,
            "problems": [p.to_dict() for p in stale],
        }

    return {
        "status": "PASS",
        "checked_symbols": checked_symbols,
        "updated": False,
        "problems": [],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify formal-model-to-code AST/symbol drift")
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Repository root directory")
    parser.add_argument("--manifest", type=Path, required=True, help="Path to modelled-code.json")
    parser.add_argument("--model-dir", type=Path, default=None, help="Directory holding formal models (defaults to manifest parent)")
    parser.add_argument("--update", action="store_true", help="Refresh sha256 digests when structural checks pass")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit structured JSON output")
    args = parser.parse_args(argv)

    result = check_drift(args.root, args.manifest, model_dir=args.model_dir, update=args.update)
    if args.as_json:
        stream = sys.stdout if result["status"] == "PASS" else sys.stderr
        print(json.dumps(result, indent=2), file=stream)
        return 0 if result["status"] == "PASS" else 1

    if result["status"] != "PASS":
        print(f"error[AUDIT-E-DRIFT]: modelled code drift detected for {args.manifest.name}:", file=sys.stderr)
        for prob in result["problems"]:
            print(f"  - [{prob['code']}] {prob['message']}", file=sys.stderr)
        print(
            "  try: review the named formal models against the new code, then run:\n"
            f"       python verify_model_drift.py --root {args.root} --manifest {args.manifest} --update",
            file=sys.stderr,
        )
        return 1

    verb = "Recorded" if result.get("updated") else "Checked"
    print(f"{verb} {result['checked_symbols']} modelled symbols in {args.manifest.name}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
