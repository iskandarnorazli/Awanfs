"""Microbenchmark comparing cached seek_read/pread against mmap copy for 4 KiB blocks (#684).

    python benchmarks/read_vs_mmap_probe.py [--ops 100000] [--file-mib 48] [--report out.md]

Compiles `benchmarks/read_vs_mmap_probe.rs` with `rustc -O` into a temporary directory,
runs it against a temporary file in `--dir`, parses its output, and prints/saves a
markdown report starting with its exact command.
"""
import argparse
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any, Dict, List, Optional

HERE = os.path.dirname(os.path.abspath(__file__))
RUST_SRC = os.path.join(HERE, "read_vs_mmap_probe.rs")


def find_rustc() -> str:
    found = shutil.which("rustc")
    if found:
        return found
    exe = ".exe" if os.name == "nt" else ""
    candidate = os.path.join(os.path.expanduser("~"), ".cargo", "bin", f"rustc{exe}")
    if os.path.isfile(candidate):
        return candidate
    raise FileNotFoundError("rustc not found on PATH or in ~/.cargo/bin")


def _parse_kv_line(line: str, expected_prefix: Optional[str] = None) -> Dict[str, str]:
    tokens = line.strip().split()
    if expected_prefix is not None:
        if not tokens or tokens[0] != expected_prefix:
            got = tokens[0] if tokens else ""
            raise ValueError(f"expected line starting with {expected_prefix!r}, got {got!r}")
        tokens = tokens[1:]
    fields: Dict[str, str] = {}
    for token in tokens:
        if "=" not in token:
            raise ValueError(f"expected key=value token, got {token!r}")
        k, v = token.split("=", 1)
        fields[k] = v
    return fields


def parse_probe_output(text: str) -> Dict[str, Any]:
    """Parses stdout from `read_vs_mmap_probe.rs` and verifies checksums match."""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if len(lines) < 4:
        raise ValueError(f"expected 4 output lines, got {len(lines)}: {text!r}")

    meta = _parse_kv_line(lines[0])
    seek = _parse_kv_line(lines[1], "seek_read")
    mmap = _parse_kv_line(lines[2], "mmap_copy")
    ratio = _parse_kv_line(lines[3], "ratio")

    for required in ("os", "arch", "file_bytes", "block_bytes", "ops", "seed"):
        if required not in meta:
            raise ValueError(f"missing metadata field {required!r}")
    for section_name, section in (("seek_read", seek), ("mmap_copy", mmap)):
        for required in ("median_ns", "p99_ns", "mean_ns", "total_ms", "checksum"):
            if required not in section:
                raise ValueError(f"missing {section_name} field {required!r}")
    for required in ("median_x", "p99_x", "mean_x"):
        if required not in ratio:
            raise ValueError(f"missing ratio field {required!r}")

    if seek["checksum"] != mmap["checksum"]:
        raise ValueError(
            f"checksum mismatch: seek={seek['checksum']} mmap={mmap['checksum']}"
        )

    return {
        "os": meta["os"],
        "arch": meta["arch"],
        "file_bytes": int(meta["file_bytes"]),
        "block_bytes": int(meta["block_bytes"]),
        "ops": int(meta["ops"]),
        "seed": int(meta["seed"]),
        "seek_read": {
            "median_ns": int(seek["median_ns"]),
            "p99_ns": int(seek["p99_ns"]),
            "mean_ns": float(seek["mean_ns"]),
            "total_ms": float(seek["total_ms"]),
            "checksum": int(seek["checksum"]),
        },
        "mmap_copy": {
            "median_ns": int(mmap["median_ns"]),
            "p99_ns": int(mmap["p99_ns"]),
            "mean_ns": float(mmap["mean_ns"]),
            "total_ms": float(mmap["total_ms"]),
            "checksum": int(mmap["checksum"]),
        },
        "ratio": {
            "median_x": float(ratio["median_x"]),
            "p99_x": float(ratio["p99_x"]),
            "mean_x": float(ratio["mean_x"]),
        },
    }


def render_markdown(parsed: Dict[str, Any], command: str) -> str:
    seek = parsed["seek_read"]
    mmap = parsed["mmap_copy"]
    ratio = parsed["ratio"]
    lines = [
        f"Command: `{command}`",
        "",
        f"# Cached seek_read/pread vs mmap copy ({time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())})",
        "",
        f"- **Machine:** {platform.node()} ({platform.platform()}, {os.cpu_count()} CPUs, {parsed['os']}/{parsed['arch']})",
        f"- **Workload:** {parsed['ops']:,} random {parsed['block_bytes']} B reads/copies across a {parsed['file_bytes'] // (1024 * 1024)} MiB cached file (seed {parsed['seed']}).",
        "",
        "| Method | Median (ns/op) | P99 (ns/op) | Mean (ns/op) | Total (ms) |",
        "|---|---|---|---|---|",
        f"| seek_read / pread | {seek['median_ns']} | {seek['p99_ns']} | {seek['mean_ns']:.2f} | {seek['total_ms']:.2f} |",
        f"| mmap copy | {mmap['median_ns']} | {mmap['p99_ns']} | {mmap['mean_ns']:.2f} | {mmap['total_ms']:.2f} |",
        f"| Ratio (seek_read / mmap) | {ratio['median_x']:.2f}x | {ratio['p99_x']:.2f}x | {ratio['mean_x']:.2f}x | - |",
        "",
    ]
    return "\n".join(lines)


def run_probe(
    work_dir: str,
    file_mib: int = 48,
    ops: int = 100_000,
    block_bytes: int = 4096,
    seed: int = 42,
) -> Dict[str, Any]:
    rustc = find_rustc()
    exe = ".exe" if os.name == "nt" else ""
    with tempfile.TemporaryDirectory(prefix="e1_bin_", dir=work_dir) as build_dir:
        bin_path = os.path.join(build_dir, f"read_vs_mmap_probe{exe}")
        subprocess.run([rustc, "-O", RUST_SRC, "-o", bin_path], check=True)
        proc = subprocess.run(
            [
                bin_path,
                "--dir", work_dir,
                "--file-mib", str(file_mib),
                "--ops", str(ops),
                "--block-bytes", str(block_bytes),
                "--seed", str(seed),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
    return parse_probe_output(proc.stdout)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dir", default=os.environ.get("RUNNER_TEMP") or tempfile.gettempdir())
    ap.add_argument("--file-mib", type=int, default=48)
    ap.add_argument("--ops", type=int, default=100_000)
    ap.add_argument("--block-bytes", type=int, default=4096)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--report", default="")
    args = ap.parse_args(argv)

    os.makedirs(args.dir, exist_ok=True)
    raw_args = argv if argv is not None else sys.argv[1:]
    cmd = "python benchmarks/read_vs_mmap_probe.py" + (
        " " + " ".join(raw_args) if raw_args else ""
    )
    parsed = run_probe(
        work_dir=args.dir,
        file_mib=args.file_mib,
        ops=args.ops,
        block_bytes=args.block_bytes,
        seed=args.seed,
    )
    text = render_markdown(parsed, cmd)
    print(text)
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            fh.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
