"""Bidirectional CI auto-discovery parity checker (#866, P2-08).

    python3 scripts/check_ci_discovery.py

Verifies bidirectional parity between on-disk verification assets and CI workflows:
1. Every fuzz target in `server/fuzz/fuzz_targets/*.rs` appears in `.github/workflows/fuzz.yml`
   and `.github/workflows/fuzz-rc.yml` (and vice versa).
2. Every Rust source file under `server/src/` containing `#[kani::proof]` appears in
   `.github/workflows/kani.yml` `paths` (and vice versa, excluding `Cargo.toml` / `kani.yml`).
3. Every `.tla` module under `verification/tla/` is referenced by `verification/run_tlc.sh`
   (and every module named in `run_tlc.sh` exists as `<module>.tla`).
4. Every `.github/workflows/*.yml` file parses as valid YAML (via PyYAML when installed, plus
   a stdlib block-scalar indentation guard so unindented `run: |` lines fail immediately, #875).
"""
import os
import re
import sys

try:
    import yaml  # type: ignore
except ImportError:  # pragma: no cover - CI installs pyyaml; stdlib guard still runs
    yaml = None

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def parse_fuzz_matrix(yaml_text):
    m = re.search(r"^\s*target:\s*\[([^\]]+)\]", yaml_text, re.MULTILINE)
    if not m:
        return set()
    return {t.strip().strip("'\"") for t in m.group(1).split(",") if t.strip()}


def discover_fuzz_targets(root=ROOT):
    d = os.path.join(root, "server", "fuzz", "fuzz_targets")
    if not os.path.isdir(d):
        return set()
    return {
        os.path.splitext(f)[0]
        for f in os.listdir(d)
        if f.endswith(".rs") and os.path.isfile(os.path.join(d, f))
    }


def discover_kani_files(root=ROOT):
    src_root = os.path.join(root, "server", "src")
    found = set()
    if not os.path.isdir(src_root):
        return found
    for dirpath, _, files in os.walk(src_root):
        for f in files:
            if not f.endswith(".rs"):
                continue
            full = os.path.join(dirpath, f)
            if "#[kani::proof]" in _read(full):
                found.add(os.path.relpath(full, root).replace("\\", "/"))
    return found


def parse_kani_paths(yaml_text):
    out = set()
    for m in re.finditer(r'^\s*-\s*["\']?(server/src/[^"\'\s]+)["\']?', yaml_text, re.MULTILINE):
        out.add(m.group(1))
    return out


def discover_tla_modules(root=ROOT):
    tla_dir = os.path.join(root, "verification", "tla")
    if not os.path.isdir(tla_dir):
        return set()
    return {
        os.path.splitext(f)[0]
        for f in os.listdir(tla_dir)
        if f.endswith(".tla") and os.path.isfile(os.path.join(tla_dir, f))
    }


def parse_tlc_modules(sh_text):
    return set(re.findall(r"\bmodule=([A-Za-z0-9_]+)\b", sh_text))


def expand_tla_extends(modules, root=ROOT):
    """Include local `.tla` helper modules transitively imported via `EXTENDS`."""
    tla_dir = os.path.join(root, "verification", "tla")
    covered = set(modules)
    queue = list(modules)
    while queue:
        mod = queue.pop()
        path = os.path.join(tla_dir, f"{mod}.tla")
        if not os.path.isfile(path):
            continue
        text = _read(path)
        for m in re.finditer(r"^\s*EXTENDS\s+([^\n]+)", text, re.MULTILINE):
            for dep in m.group(1).split(","):
                dep_name = dep.strip()
                if dep_name and dep_name not in covered and os.path.isfile(os.path.join(tla_dir, f"{dep_name}.tla")):
                    covered.add(dep_name)
                    queue.append(dep_name)
    return covered


def check_workflow_yaml(root=ROOT):
    """Validate every `.github/workflows/*.yml` file for YAML syntax and block-scalar indentation."""
    problems = []
    wf_dir = os.path.join(root, ".github", "workflows")
    if not os.path.isdir(wf_dir):
        return problems
    for name in sorted(os.listdir(wf_dir)):
        if not name.endswith((".yml", ".yaml")):
            continue
        rel = f".github/workflows/{name}"
        text = _read(os.path.join(wf_dir, name))
        if yaml is not None:
            try:
                parsed = yaml.safe_load(text)
                if not isinstance(parsed, dict):
                    problems.append(f"{rel}: workflow YAML root must be a mapping")
            except Exception as exc:
                problems.append(f"{rel}: invalid YAML syntax: {exc}")
                continue
        # Stdlib block-scalar indentation check so syntax errors like unindented `run: |`
        # lines are caught even when PyYAML is not installed locally (#875).
        in_block = None
        for lineno, line in enumerate(text.splitlines(), 1):
            if in_block is not None:
                if not line.strip():
                    continue
                indent = len(line) - len(line.lstrip(" "))
                if indent <= in_block:
                    stripped = line.lstrip(" ")
                    if not (stripped.startswith("- ") or ":" in stripped or stripped.startswith("#")):
                        problems.append(
                            f"{rel}:{lineno}: unindented line inside YAML block scalar: {line!r}"
                        )
                        break
                    in_block = None
            stripped_r = line.rstrip()
            if stripped_r.endswith((": |", ": |-", ": |+", ": >", ": >-", ": >+")):
                in_block = len(line) - len(line.lstrip(" "))
    return problems


def parse_tsan_tests(yaml_text):
    """Extract `--test <name>` targets invoked in `.github/workflows/security.yml`."""
    return set(re.findall(r"--test\s+([A-Za-z0-9_]+)", yaml_text))


def parse_security_test_paths(yaml_text):
    """Extract `server/tests/<name>.rs` path filters listed in `security.yml`."""
    return set(re.findall(r"server/tests/([A-Za-z0-9_]+)\.rs", yaml_text))


def check_all(root=ROOT):
    problems = []
    problems.extend(check_workflow_yaml(root))

    # 1. Fuzz target bidirectional parity (fuzz.yml + fuzz-rc.yml)
    disk_fuzz = discover_fuzz_targets(root)
    for wf in (".github/workflows/fuzz.yml", ".github/workflows/fuzz-rc.yml"):
        wf_path = os.path.join(root, wf)
        if not os.path.isfile(wf_path):
            problems.append(f"{wf}: workflow file missing")
            continue
        wf_targets = parse_fuzz_matrix(_read(wf_path))
        for missing in sorted(disk_fuzz - wf_targets):
            problems.append(f"{wf}: missing fuzz target '{missing}' found in server/fuzz/fuzz_targets/")
        for extra in sorted(wf_targets - disk_fuzz):
            problems.append(f"{wf}: listed fuzz target '{extra}' does not exist in server/fuzz/fuzz_targets/")

    # 2. Kani file bidirectional parity (kani.yml paths vs #[kani::proof] files)
    disk_kani = discover_kani_files(root)
    kani_wf = os.path.join(root, ".github/workflows/kani.yml")
    if not os.path.isfile(kani_wf):
        problems.append(".github/workflows/kani.yml: workflow file missing")
    else:
        wf_kani = parse_kani_paths(_read(kani_wf))
        for missing in sorted(disk_kani - wf_kani):
            problems.append(f".github/workflows/kani.yml: missing #[kani::proof] file '{missing}' in paths")
        for extra in sorted(wf_kani - disk_kani):
            problems.append(f".github/workflows/kani.yml: path '{extra}' contains no #[kani::proof] harness")

    # 3. TLA+ spec bidirectional parity (verification/tla/*.tla vs verification/run_tlc.sh)
    disk_tla = discover_tla_modules(root)
    tlc_sh = os.path.join(root, "verification", "run_tlc.sh")
    if not os.path.isfile(tlc_sh):
        problems.append("verification/run_tlc.sh: script missing")
    else:
        sh_tla = parse_tlc_modules(_read(tlc_sh))
        covered_tla = expand_tla_extends(sh_tla, root=root)
        for missing in sorted(disk_tla - covered_tla):
            problems.append(f"verification/run_tlc.sh: missing TLA+ module '{missing}.tla'")
        for extra in sorted(sh_tla - disk_tla):
            problems.append(f"verification/run_tlc.sh: references missing TLA+ module '{extra}.tla'")

    # 4. v0.6.0 governance verifiers & verify_drive self-test wired into ci.yml when present.
    ci_wf = os.path.join(root, ".github", "workflows", "ci.yml")
    if os.path.isfile(ci_wf):
        ci_text = _read(ci_wf)
        required_wiring = [
            ("verification/tla/modelled-code.json", "verify_model_drift.py"),
            ("layers.json", "verify_layers.py"),
            ("contracts/client-parity/rpc_coverage.json", "verify_coop_gates.py"),
            ("scripts/test_verify_drive.sh", "scripts/test_verify_drive.sh"),
        ]
        for artifact, needle in required_wiring:
            if os.path.isfile(os.path.join(root, artifact)) and needle not in ci_text:
                problems.append(
                    f".github/workflows/ci.yml: '{artifact}' exists on disk but '{needle}' is not wired into CI"
                )

    # 5. security.yml paths <-> tsan test targets parity when security.yml exists.
    sec_wf = os.path.join(root, ".github", "workflows", "security.yml")
    if os.path.isfile(sec_wf):
        sec_text = _read(sec_wf)
        tsan_tests = parse_tsan_tests(sec_text)
        sec_paths = parse_security_test_paths(sec_text)
        for missing in sorted(tsan_tests - sec_paths):
            problems.append(
                f".github/workflows/security.yml: tsan runs '--test {missing}' but 'server/tests/{missing}.rs' is missing from paths"
            )
        for extra in sorted(sec_paths - tsan_tests):
            problems.append(
                f".github/workflows/security.yml: paths lists 'server/tests/{extra}.rs' which is not run by tsan"
            )

    # 6. Homebrew formula <-> homebrew.yml parity when packaging/homebrew/awanfs.rb exists (#658).
    brew_formula = os.path.join(root, "packaging", "homebrew", "awanfs.rb")
    brew_wf = os.path.join(root, ".github", "workflows", "homebrew.yml")
    if os.path.isfile(brew_formula):
        if not os.path.isfile(brew_wf):
            problems.append(".github/workflows/homebrew.yml: workflow file missing for packaging/homebrew/awanfs.rb")
        else:
            brew_text = _read(brew_wf)
            for needle in ("macos-latest", "packaging/homebrew/**", "brew audit --strict", "brew test"):
                if needle not in brew_text:
                    problems.append(
                        f".github/workflows/homebrew.yml: missing required Homebrew gate token '{needle}'"
                    )

    return problems


def main(argv=None):
    args = argv if argv is not None else sys.argv[1:]
    root = args[0] if args else ROOT
    probs = check_all(root)
    for p in probs:
        print(p)
    if not probs:
        print("ci discovery: fuzz targets, Kani files, and TLA+ modules are in bidirectional parity")
    return 1 if probs else 0


if __name__ == "__main__":
    sys.exit(main())
