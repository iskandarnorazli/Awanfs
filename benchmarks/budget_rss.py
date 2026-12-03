"""Does `--memory-budget` hold? (#127 gate line 2)

Starts the server with one budget, drives `--concurrency` clients doing PUTs and then GETs of
one object size, and reports its peak RSS against the budget plus a stated overhead.

    python benchmarks/budget_rss.py --server-bin server/target/release/awanfs \
        --budget 256MiB --concurrency 64 --size 1MiB --duration 10

Exit codes: 0 under the ceiling, 1 over it or not measured (a phase that moved no bytes),
2 the server did not start.

The ceiling is the budget plus `--overhead` MiB. The overhead is the binary, the runtime, the
volume mapping's resident pages and the index; it is not part of the budget, which bounds the
payload cache and the in-flight request bodies. State the overhead you measured, do not raise it
to make a run pass.
"""
import argparse
import os
import platform
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from run_warp_benchmark import (  # noqa: E402
    DEFAULT_WARP_ACCESS_KEY,
    DEFAULT_WARP_SECRET_KEY,
    PeakRssSampler,
    ensure_bucket_http,
    find_warp_binary,
    get_free_port,
    get_process_peak_rss_mb,
    parse_proc_status,
    resolve_driver,
    run_workload_phase,
)

from ratio_check import wait_port  # noqa: E402

SIZES = {"4KiB": 4096, "64KiB": 65536, "1MiB": 1 << 20, "4MiB": 4 << 20, "16MiB": 16 << 20}


def start_server(
    server_bin: str,
    budget: str,
    data_dir: str,
    env_extra=None,
    auth: "tuple[str, str] | None" = None,
) -> "tuple[subprocess.Popen, int]":
    port = get_free_port()
    env = dict(os.environ, **(env_extra or {}))
    argv = [server_bin, "--port", str(port), "--data-dir", data_dir]
    if auth is not None:
        env["AWANFS_ACCESS_KEY"] = auth[0]
        env["AWANFS_SECRET_KEY"] = auth[1]
    else:
        argv.append("--allow-anonymous")
    argv.extend(["--memory-budget", budget, "--auto-compaction", "off"])
    # The server's output goes to a file in its data directory, never a pipe: it writes one JSON
    # line per request to stderr, and a pipe nobody reads fills and stops the server (#135).
    # The first two runs of this script hung exactly that way (43433893855, 43433917911).
    log_path = os.path.join(data_dir, "server.log")
    with open(log_path, "ab") as log:
        proc = subprocess.Popen(
            argv,
            stdout=log, stderr=subprocess.STDOUT, env=env,
        )
    print(f"server log: {log_path}", flush=True)
    if not wait_port(port, timeout=40.0):
        proc.kill()
        sys.exit(f"the server did not answer on port {port}")
    return proc, port


_ORIG_START_SERVER = start_server


def parse_status(text: str) -> dict:
    """RssAnon, RssFile and RssShmem in MiB from the text of /proc/<pid>/status (Linux)."""
    return {k: v for k, v in parse_proc_status(text).items() if k in ("RssAnon", "RssFile", "RssShmem")}


class RssSplit(PeakRssSampler):
    """The highest split memory seen while a phase runs:
    - Linux: RssAnon (heap) and RssFile (pages of mapped files) from /proc/<pid>/status.
    - Windows: private and wset from psutil memory_full_info() (or Win32 PROCESS_MEMORY_COUNTERS_EX).
    Fields stay None when unavailable and the report says "not measured"."""

    @property
    def anon(self):
        return self.rss_anon_mb

    @anon.setter
    def anon(self, val):
        self.rss_anon_mb = val

    @property
    def file(self):
        return self.rss_file_mb

    @file.setter
    def file(self, val):
        self.rss_file_mb = val

    @property
    def private(self):
        return self.win_private_mb

    @private.setter
    def private(self, val):
        self.win_private_mb = val

    @property
    def wset(self):
        return self.win_wset_mb

    @wset.setter
    def wset(self, val):
        self.win_wset_mb = val


def server_env(pairs) -> dict:
    """NAME=VALUE strings to a dict; anything without '=' is an error, so a typo cannot pass as a
    variable that was never set."""
    out = {}
    for p in pairs:
        k, sep, v = p.partition("=")
        if not sep or not k:
            raise SystemExit(f"--server-env {p!r}: give NAME=VALUE")
        out[k] = v
    return out


def process_env(pid: int, name: str):
    """The value of `name` in a running process's environment (Linux /proc), "unset" when it is
    not there, or None when it cannot be read. Proves an experiment's variable reached the server."""
    try:
        with open(f"/proc/{pid}/environ", "rb") as fh:
            items = fh.read().split(b"\0")
    except OSError:
        return None
    for it in items:
        k, _, v = it.partition(b"=")
        if k.decode(errors="replace") == name:
            return v.decode(errors="replace")
    return "unset"


def mib_or_nm(x) -> str:
    return "not measured" if x is None else f"{x:.1f}"


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser()
    ap.add_argument("--server-bin", required=True)
    ap.add_argument("--budget", default="256MiB")
    ap.add_argument("--budget-mib", type=float, default=256.0, help="the same budget in MiB, for the arithmetic")
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--size", default="1MiB", choices=sorted(SIZES))
    ap.add_argument("--duration", type=float, default=10.0)
    ap.add_argument("--overhead", type=float, default=200.0, help="MiB outside the budget; state what you measured")
    ap.add_argument("--data-dir", default=os.path.join(".tmp", "budget_rss"))
    ap.add_argument("--report", default="")
    ap.add_argument("--server-env", action="append", default=[], metavar="NAME=VALUE",
                    help="set NAME=VALUE in the server's environment; repeatable. For allocator experiments "
                         "(#127), e.g. MALLOC_ARENA_MAX=2 or MALLOC_MMAP_THRESHOLD_=131072")
    ap.add_argument("--unique-keys", action="store_true",
                    help="write a new key on every PUT instead of reusing the warm-up pool (#218)")
    ap.add_argument("--driver", choices=("auto", "warp", "python"), default="auto",
                    help="load generator driver (default: auto)")
    ap.add_argument("--warp-bin", default=None, help="path to MinIO warp binary")
    ap.add_argument("--put-file-ceiling", type=float, default=None, metavar="MIB",
                    help="fail when the PUT phase's file pages (RssFile, Linux) exceed this: a PUT that "
                         "faults stored payloads into memory (#126, #605)")
    return ap


def ceiling_mib(budget_mib: float, overhead: float) -> float:
    """What peak RSS may reach: the budget plus the overhead outside it."""
    return budget_mib + overhead


def over_ceiling(peak_mib: float, budget_mib: float, overhead: float) -> bool:
    return peak_mib > ceiling_mib(budget_mib, overhead)


def put_file_pages(rows):
    """The PUT phase's file pages (RssFile) in MiB, or None when not measured (Windows)."""
    for row in rows:
        if row[0] == "put" and len(row) > 6:
            return row[6]
    return None


def verdict(rows, peak_mib: float, budget_mib: float, overhead: float, size_bytes: int,
            put_file_ceiling: "float | None" = None) -> "tuple[str, list]":
    """("ok" | "OVER" | "NOT MEASURED", reasons). A phase that moved fewer bytes than one object
    did not measure anything: the first runs of this script answered every request 404
    (no bucket) and reported 532 ops/s, 0.00 MiB/s and an idle server's 17 MiB as "ok"."""
    reasons = []
    for mode, mib, ops, _p99, _rss, *_ in rows:
        if mib * (1 << 20) < size_bytes:
            reasons.append(f"{mode} moved {mib:.2f} MiB/s at {ops:.1f} ops/s: the requests failed")
    if reasons:
        return "NOT MEASURED", reasons
    over = []
    if over_ceiling(peak_mib, budget_mib, overhead):
        over.append(f"peak RSS {peak_mib:.1f} MiB over {ceiling_mib(budget_mib, overhead):.1f} MiB")
    put_file = put_file_pages(rows)
    if put_file_ceiling is not None and put_file is not None and put_file > put_file_ceiling:
        over.append(f"put phase file pages {put_file:.1f} MiB over {put_file_ceiling:.1f} MiB: "
                    "a PUT faults stored payloads into memory (#126)")
    return ("OVER", over) if over else ("ok", [])


def metric(text: str, name: str):
    """The value of `name` in a Prometheus text page, or None."""
    for line in text.splitlines():
        if line.startswith(name + " "):
            try:
                return float(line.split()[1])
            except (IndexError, ValueError):
                return None
    return None


def cache_mib(port: int):
    """awanfs_payload_cache_bytes in MiB, or None when the page cannot be read. Read at the end of
    a phase: the cache only grows during one, up to its cap, so that is its peak."""
    import http.client
    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10.0)
        conn.request("GET", "/_awanfs/metrics")
        resp = conn.getresponse()
        text = resp.read().decode("utf-8", "replace")
        conn.close()
    except OSError:
        return None
    v = metric(text, "awanfs_payload_cache_bytes")
    return None if v is None else v / (1 << 20)


def create_bucket(port: int, bucket: str, auth: "tuple[str, str] | None" = None) -> None:
    """The phases write into `bucket`, so it has to exist, or every request answers 404."""
    status = ensure_bucket_http("127.0.0.1", port, bucket, auth=auth, timeout=10.0)
    if status != 200:
        sys.exit(f"could not create bucket {bucket}: HTTP {status}")


def _detect_split_kind(rows) -> str:
    for row in rows:
        anon, filep = row[5], row[6]
        if anon is not None or filep is not None:
            return "linux"
        if len(row) >= 10 and (row[8] is not None or row[9] is not None):
            return "windows"
    return "windows" if sys.platform == "win32" else "linux"


def format_report(
    cmd: str,
    budget: str,
    budget_mib: float,
    overhead: float,
    rows: list,
    peak: float,
    seen_env: dict,
    size_bytes: int,
    split_kind: "str | None" = None,
    now=None,
    env_extra: "dict | None" = None,
    put_file_ceiling: "float | None" = None,
) -> str:
    ceiling = ceiling_mib(budget_mib, overhead)
    result, reasons = verdict(rows, peak, budget_mib, overhead, size_bytes, put_file_ceiling)
    kind = split_kind or _detect_split_kind(rows)
    if kind == "windows":
        header = ("| phase | MiB/s | ops/s | P99 ms | peak RSS MiB | "
                  "peak private bytes (private) MiB | peak working set (wset) MiB | "
                  "payload cache MiB | private less cache MiB |")
    else:
        header = ("| phase | MiB/s | ops/s | P99 ms | peak RSS MiB | "
                  "peak heap (RssAnon) MiB | peak file pages (RssFile) MiB | "
                  "payload cache MiB | heap less cache MiB |")
    asked = env_extra if env_extra is not None else seen_env
    lines = [
        f"Command: `{cmd}`",
        "",
        f"# Does --memory-budget {budget} hold? ({time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime(now))})",
        "",
        f"Machine: {platform.node()} ({platform.platform()}, {os.cpu_count()} CPUs).",
        "",
        "Server environment: " + ("; ".join(
            f"{k}={v} asked, the server's own environment has "
            f"{'not measured' if seen_env.get(k) is None else seen_env[k]}"
            for k, v in asked.items()) or "nothing extra") + ".",
        "",
        header,
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        mode, mib, ops, p99, rss, anon, filep, cache = row[:8]
        private = row[8] if len(row) > 8 else None
        wset = row[9] if len(row) > 9 else None
        if kind == "windows":
            c1, c2 = private, wset
        else:
            c1, c2 = anon, filep
        rest = None if c1 is None or cache is None else c1 - cache
        lines.append(f"| {mode} | {mib:.2f} | {ops:.1f} | {p99:.2f} | {mib_or_nm(rss)} | {mib_or_nm(c1)} | {mib_or_nm(c2)} "
                     f"| {mib_or_nm(cache)} | {mib_or_nm(rest)} |")
    lines += [
        "",
        f"Peak RSS {peak:.1f} MiB against a ceiling of {ceiling:.1f} MiB "
        f"(budget {budget_mib:.0f} + overhead {overhead:.0f}): **{result}**."
        + ("".join(f"\n- {r}" for r in reasons)),
        "",
    ]
    if put_file_ceiling is not None:
        pf = put_file_pages(rows)
        lines += [
            ("PUT-phase file pages not measured (no RssFile on this platform); "
             f"the ceiling of {put_file_ceiling:.1f} MiB was not checked.") if pf is None else
            f"PUT-phase file pages {pf:.1f} MiB against a ceiling of {put_file_ceiling:.1f} MiB.",
            "",
        ]
    lines += [
        "The budget bounds the payload cache and the bytes in-flight request bodies hold. The "
        "overhead above it is the binary, the runtime, the resident pages of the volume mapping "
        "and the index.",
        "",
    ]
    return "\n".join(lines)


def main(argv=None) -> int:
    a = build_parser().parse_args(argv)

    if a.driver == "auto" and a.warp_bin is None and start_server is not _ORIG_START_SERVER:
        warp_bin = None
    else:
        warp_bin = find_warp_binary(a.warp_bin)
    try:
        resolved_driver = resolve_driver(a.driver, warp_bin=warp_bin)
    except RuntimeError as e:
        print(f"budget check setup failed: {e}", file=sys.stderr)
        return 2

    os.makedirs(a.data_dir, exist_ok=True)
    env_extra = server_env(a.server_env)
    use_warp = resolved_driver == "warp"
    auth = (DEFAULT_WARP_ACCESS_KEY, DEFAULT_WARP_SECRET_KEY) if use_warp else None
    if use_warp:
        proc, port = start_server(a.server_bin, a.budget, a.data_dir, env_extra, auth=auth)
    else:
        proc, port = start_server(a.server_bin, a.budget, a.data_dir, env_extra)
    seen_env = {k: process_env(proc.pid, k) for k in env_extra}
    rows, peak = [], 0.0
    try:
        if use_warp:
            create_bucket(port, "budget", auth=auth)
        else:
            create_bucket(port, "budget")
        for mode in ("put", "get"):
            with RssSplit(proc.pid) as split:
                if use_warp:
                    m = run_workload_phase(
                        "127.0.0.1", port, "budget", SIZES[a.size], a.concurrency,
                        a.duration, mode, server_pid=proc.pid,
                        unique_keys=(a.unique_keys and mode == "put"),
                        driver="warp", warp_bin=warp_bin, access_key=auth[0], secret_key=auth[1],
                    )
                else:
                    m = run_workload_phase(
                        "127.0.0.1", port, "budget", SIZES[a.size], a.concurrency,
                        a.duration, mode, server_pid=proc.pid,
                        unique_keys=(a.unique_keys and mode == "put"),
                    )
            peak = max(peak, get_process_peak_rss_mb(proc.pid), split.peak_rss_mb or 0.0)
            rows.append((mode, m.mib_per_sec, m.ops_per_sec, m.p99_ms, peak,
                         split.anon, split.file, cache_mib(port), split.private, split.wset))
    finally:
        proc.kill()
        proc.wait()

    result, reasons = verdict(rows, peak, a.budget_mib, a.overhead, SIZES[a.size], a.put_file_ceiling)
    cmd = (f"python benchmarks/budget_rss.py --budget {a.budget} --concurrency {a.concurrency} "
           f"--size {a.size} --duration {a.duration} --overhead {a.overhead}"
           + (" --unique-keys" if a.unique_keys else "")
           + (f" --put-file-ceiling {a.put_file_ceiling:g}" if a.put_file_ceiling is not None else ""))
    report = format_report(cmd, a.budget, a.budget_mib, a.overhead, rows, peak, seen_env, SIZES[a.size],
                           env_extra=env_extra, put_file_ceiling=a.put_file_ceiling)
    print(report)
    if a.report:
        with open(a.report, "w", encoding="utf-8") as fh:
            fh.write(report)
    if result != "ok":
        print(f"\nbudget check {result}: " + "; ".join(reasons))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
