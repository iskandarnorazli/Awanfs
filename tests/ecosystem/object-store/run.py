"""Wrapper running the isolated Rust object_store harness (#731)."""

import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CRATE_DIR = Path(__file__).resolve().parent
CONNECTOR = "object-store"
FLAGS = [
    "with_endpoint(...)",
    "with_allow_http(true)",
    "with_virtual_hosted_style_request(false)",
]


def main() -> int:
    cfg = common.env_config()
    try:
        common.ensure_bucket(cfg)
    except Exception as exc:
        common.emit(CONNECTOR, "object_store/unknown", False, 0.0, FLAGS, f"ensure_bucket: {exc}")
        return 1

    bin_name = "compat-object-store.exe" if sys.platform == "win32" else "compat-object-store"
    bin_path = CRATE_DIR / "target" / "release" / bin_name
    if bin_path.exists():
        cmd = [str(bin_path)]
    else:
        cmd = ["cargo", "run", "--release", "--quiet", "--manifest-path", str(CRATE_DIR / "Cargo.toml")]

    proc = subprocess.run(cmd, cwd=str(CRATE_DIR), env=os.environ.copy(), capture_output=True, text=True, timeout=300)
    for line in proc.stdout.splitlines():
        if line.strip().startswith("{"):
            sys.stdout.write(line.strip() + "\n")
            sys.stdout.flush()
            return proc.returncode

    err = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()[-400:]
    common.emit(CONNECTOR, "object_store/unknown", False, 0.0, FLAGS, err)
    return 1


if __name__ == "__main__":
    sys.exit(main())
