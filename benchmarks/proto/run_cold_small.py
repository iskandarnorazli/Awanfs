"""True cold-GET vs warm-GET small-object benchmark on Linux.

Measures 4 KiB (32,768 objects = 128 MiB) and 64 KiB (4,096 objects = 256 MiB) at c=64
across AwanFS, MinIO, and RustFS defaults, plus an AwanFS --memory-budget 96M diagnostic
row comparing true cold disk reads against OS-page-cache hits with payload-cache misses.
"""
import argparse
import http.client
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

BENCH_DIR = str(Path(__file__).resolve().parents[1])
if BENCH_DIR not in sys.path:
    sys.path.insert(0, BENCH_DIR)

import core_scaling as cs  # noqa: E402

MIB = 1024 * 1024
_RECORDED_LAUNCHES: Dict[int, Tuple[List[str], int, str, Optional[dict]]] = {}
_ORIG_SPAWN = cs._spawn_pinned


def _recording_spawn(argv: List[str], n_cores: int, log_path: str, env: Optional[dict] = None) -> subprocess.Popen:
    proc = _ORIG_SPAWN(argv, n_cores, log_path, env=env)
    _RECORDED_LAUNCHES[proc.pid] = (list(argv), n_cores, log_path, env)
    return proc


cs._spawn_pinned = _recording_spawn


def _restart_recorded(proc: subprocess.Popen) -> subprocess.Popen:
    argv, n_cores, log_path, env = _RECORDED_LAUNCHES[proc.pid]
    return cs._spawn_pinned(argv, n_cores, log_path + ".restart", env=env)


def _read_proc_meminfo() -> Dict[str, int]:
    out: Dict[str, int] = {}
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) >= 2 and parts[0].endswith(":"):
                    out[parts[0][:-1]] = int(parts[1]) * 1024
    except (OSError, ValueError):
        pass
    return out


def _read_proc_io(pid: Optional[int]) -> Optional[Dict[str, int]]:
    if pid is None:
        return None
    out: Dict[str, int] = {}
    try:
        with open(f"/proc/{pid}/io", "r", encoding="utf-8") as fh:
            for line in fh:
                if ":" in line:
                    k, v = line.split(":", 1)
                    out[k.strip()] = int(v.strip())
        return out
    except (OSError, ValueError):
        return None


def _drop_page_cache() -> Optional[str]:
    if not sys.platform.startswith("linux"):
        return "page cache drop needs Linux"
    try:
        subprocess.run(["sync"], check=True, timeout=120)
        r = subprocess.run(
            ["sudo", "-n", "tee", "/proc/sys/vm/drop_caches"],
            input=b"3\n",
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=120,
        )
        if r.returncode != 0:
            return "drop_caches failed: " + r.stderr.decode(errors="replace").strip()[:200]
    except Exception as e:
        return f"drop_caches failed: {e}"
    return None


def _wait_s3_ready(proc: subprocess.Popen, port: int, timeout: float = 60.0) -> Optional[str]:
    end = time.time() + timeout
    last = "no response"
    while time.time() < end:
        code = proc.poll()
        if code is not None:
            return f"exited with code {code}"
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2.0)
            conn.request("HEAD", f"/{cs.BUCKET}")
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status < 500:
                return None
            last = f"HTTP {resp.status}"
        except (OSError, http.client.HTTPException) as e:
            last = str(e)
        time.sleep(0.2)
    return f"S3 not ready within {timeout:.0f}s ({last})"


def _snapshot(label: str, step: str, proc: Optional[subprocess.Popen], port: Optional[int]) -> str:
    mem = _read_proc_meminfo()
    cached = f"{mem['Cached'] / MIB:,.1f} MiB" if "Cached" in mem else "-"
    dirty = f"{mem['Dirty'] / MIB:,.1f} MiB" if "Dirty" in mem else "-"
    pio = _read_proc_io(proc.pid) if proc is not None else None
    read_b = f"{pio['read_bytes'] / MIB:,.1f} MiB" if pio and "read_bytes" in pio else "-"
    rchar = f"{pio['rchar'] / MIB:,.1f} MiB" if pio and "rchar" in pio else "-"
    syscr = f"{pio['syscr']:,}" if pio and "syscr" in pio else "-"
    m = cs.scrape_awanfs_metrics("127.0.0.1", port) if (port is not None and "AwanFS" in label) else None
    def gm(k: str) -> str:
        return f"{int(m[k]):,}" if m and k in m else "-"
    return (
        f"| {label} | {step} | {cached} | {dirty} | {read_b} | {rchar} | {syscr} | "
        f"{gm('awanfs_disk_reads_total')} | {gm('awanfs_payload_cache_hits_total')} | "
        f"{gm('awanfs_payload_cache_misses_total')} | {gm('awanfs_payload_cache_bytes')} | "
        f"{gm('awanfs_volume_used_bytes')} |"
    )


def _run_driver(
    driver_bin: str,
    port: int,
    mode: str,
    size: int,
    count: int,
    concurrency: int,
    order: str,
    seed: int,
    prefix: str,
) -> Tuple[Optional[dict], Optional[str]]:
    argv = [
        driver_bin,
        "--mode", mode,
        "--host", f"127.0.0.1:{port}",
        "--bucket", cs.BUCKET,
        "--prefix", prefix,
        "--count", str(count),
        "--size", str(size),
        "--concurrency", str(concurrency),
        "--order", order,
        "--seed", str(seed),
    ]
    res = subprocess.run(argv, capture_output=True, text=True)
    out = res.stdout.strip().splitlines()
    parsed = None
    if out:
        try:
            parsed = json.loads(out[-1])
        except json.JSONDecodeError:
            parsed = None
    if res.returncode != 0:
        err = (parsed or {}).get("first_error") or (res.stderr.strip() or res.stdout.strip() or f"exit {res.returncode}")
        return parsed, err[:160]
    return parsed, None


def _fmt_res(res: Optional[dict], err: Optional[str]) -> Tuple[str, str]:
    if err or not res:
        return f"not measured ({err or 'no output'})", "-"
    return f"{res['ops_s']:,.0f} ops/s ({res['mib_s']:,.1f} MiB/s)", f"{res['p50_ms']:.2f} / {res['p99_ms']:.2f}"


def _run_case(
    driver_bin: str,
    label: str,
    starter,
    size: int,
    count: int,
    conc: int,
    cli_cores: List[int],
    step_rows: List[str],
    diagnostic_second_warm: bool = False,
) -> str:
    prefix = f"cold/{size}/"
    print(f"[run] {label}: size={size} count={count} c={conc}", flush=True)
    try:
        proc, port, data_dir, log_path = starter()
    except Exception as e:
        return f"| {label} | not measured ({str(e)[:120]}) | - | - | - | - | - | - |"

    cs.pin_process(os.getpid(), cli_cores)
    row_cells = [label]
    try:
        put_res, put_err = _run_driver(driver_bin, port, "put", size, count, conc, "seq", 42, prefix)
        step_rows.append(_snapshot(label, "1. after_write", proc, port))
        if put_err:
            t1, _ = _fmt_res(put_res, put_err)
            return f"| {label} | {t1} | not measured | - | not measured | - | not measured | - |"

        def restart_and_double_drop(tag: str) -> Tuple[Optional[subprocess.Popen], Optional[str]]:
            cs._stop_proc(proc)
            err = _drop_page_cache()
            step_rows.append(_snapshot(label, f"{tag}a. after_stop_drop", None, None))
            if err:
                return None, err
            new_p = _restart_recorded(proc)
            rerr = _wait_s3_ready(new_p, port, timeout=60.0)
            step_rows.append(_snapshot(label, f"{tag}b. after_restart", new_p, port))
            if rerr:
                return new_p, rerr
            derr = _drop_page_cache()
            step_rows.append(_snapshot(label, f"{tag}c. after_post_restart_drop", new_p, port))
            if derr:
                return new_p, derr
            return new_p, None

        proc, rerr = restart_and_double_drop("2")
        if rerr or proc is None:
            t1, _ = _fmt_res(put_res, None)
            return f"| {label} | {t1} | not measured ({rerr}) | - | not measured | - | not measured | - |"

        cold_rand_res, cold_rand_err = _run_driver(driver_bin, port, "get", size, count, conc, "rand", 42, prefix)
        step_rows.append(_snapshot(label, "3. after_cold_rand", proc, port))

        if diagnostic_second_warm:
            # No cache drop: measures 100% OS page-cache-warm / >60% payload-cache-miss random GET
            warm2_res, warm2_err = _run_driver(driver_bin, port, "get", size, count, conc, "rand", 43, prefix)
            step_rows.append(_snapshot(label, "4. after_warm_rand_limited_cache", proc, port))
            p_t, _ = _fmt_res(put_res, put_err)
            cr_t, cr_l = _fmt_res(cold_rand_res, cold_rand_err)
            w2_t, w2_l = _fmt_res(warm2_res, warm2_err)
            return f"| {label} | {p_t} | {cr_t} | {cr_l} | {w2_t} | {w2_l} |"

        proc, rerr2 = restart_and_double_drop("4")
        if rerr2 or proc is None:
            p_t, _ = _fmt_res(put_res, put_err)
            cr_t, cr_l = _fmt_res(cold_rand_res, cold_rand_err)
            return f"| {label} | {p_t} | {cr_t} | {cr_l} | not measured ({rerr2}) | - | not measured | - |"

        cold_seq_res, cold_seq_err = _run_driver(driver_bin, port, "get", size, count, conc, "seq", 42, prefix)
        step_rows.append(_snapshot(label, "5. after_cold_seq", proc, port))

        warm_rand_res, warm_rand_err = _run_driver(driver_bin, port, "get", size, count, conc, "rand", 43, prefix)
        step_rows.append(_snapshot(label, "6. after_warm_rand", proc, port))

        p_t, _ = _fmt_res(put_res, put_err)
        cr_t, cr_l = _fmt_res(cold_rand_res, cold_rand_err)
        cs_t, cs_l = _fmt_res(cold_seq_res, cold_seq_err)
        wr_t, wr_l = _fmt_res(warm_rand_res, warm_rand_err)
        return f"| {label} | {p_t} | {cr_t} | {cr_l} | {cs_t} | {cs_l} | {wr_t} | {wr_l} |"
    finally:
        cs._stop_proc(proc)
        shutil.rmtree(data_dir, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--driver", required=True)
    ap.add_argument("--awanfs", required=True)
    ap.add_argument("--data-dir", default="/mnt/bench")
    ap.add_argument("--output", required=True)
    ap.add_argument("--concurrency", type=int, default=64)
    a = ap.parse_args()

    total_cores = os.cpu_count() or 4
    cli_cores = list(range(2, total_cores)) if total_cores >= 4 else list(range(total_cores))
    minio_bin, mc_bin = cs.ensure_minio_binaries(None, None, auto_fetch=True)
    rustfs_bin = cs.find_rustfs_binary()

    cases = [
        ("4 KiB", 4096, 32768),
        ("64 KiB", 65536, 4096),
    ]
    servers = [
        ("AwanFS", lambda: cs._start_awanfs(a.awanfs, 2, a.data_dir, durability="group")),
        ("MinIO", lambda: cs._start_minio(minio_bin, mc_bin, 2, a.data_dir)),
        ("RustFS", lambda: cs._start_rustfs(rustfs_bin, mc_bin, 2, a.data_dir)),
    ]

    main_rows: List[str] = []
    step_rows: List[str] = []
    for sz_name, sz_bytes, cnt in cases:
        for srv_name, starter in servers:
            row = _run_case(
                a.driver,
                f"{srv_name} ({sz_name} x {cnt:,})",
                starter,
                sz_bytes,
                cnt,
                a.concurrency,
                cli_cores,
                step_rows,
            )
            main_rows.append(row)

    diag_step_rows: List[str] = []
    diag_row = _run_case(
        a.driver,
        "AwanFS --memory-budget 96M (4 KiB x 32,768 = 128 MiB)",
        lambda: cs._start_awanfs(a.awanfs, 2, a.data_dir, memory_budget="96M", durability="group"),
        4096,
        32768,
        a.concurrency,
        cli_cores,
        diag_step_rows,
        diagnostic_second_warm=True,
    )

    cmd = "python -u " + " ".join(sys.argv)
    lines = [
        f"`{cmd}`",
        "",
        f"# True Cold-GET vs Warm-GET Small Objects ({time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())})",
        "",
        f"- **Machine:** {platform.node()} ({platform.platform()}, {total_cores} logical cores)",
        f"- **Pinning:** Server on 2 logical cores `[0, 1]` (1 physical core); Go `cold_driver` on `{cli_cores}`, concurrency `{a.concurrency}`.",
        "- **Cold-GET isolation:** After writing every unique key once, the server stops, Linux page cache is dropped (`sync` + `drop_caches=3`), the server restarts and waits for S3 readiness (`HEAD < 500`), **Linux page cache is dropped a second time**, and then every key is read **once** (`Cold Random` or `Cold Seq`) before reading `Warm Random`.",
        "",
        "## Cold Random, Cold Sequential, and Warm Random GET (Default Servers)",
        "",
        "| Case | PUT Prefill | Cold Random GET | Cold Rand P50 / P99 ms | Cold Seq GET | Cold Seq P50 / P99 ms | Warm Random GET | Warm Rand P50 / P99 ms |",
        "|---|---|---|---|---|---|---|---|",
        *main_rows,
        "",
        "## Diagnostic: AwanFS Payload Cache Miss -> OS Page Cache Hit vs True Disk Miss (`--memory-budget 96M`, ~48 MiB cache < 128 MiB set)",
        "",
        "| Case | PUT Prefill | Pass 1: Cold Random GET (Disk Miss) | Pass 1 P50 / P99 ms | Pass 2: Random GET (OS Page Cache Warm, >60% App Cache Miss) | Pass 2 P50 / P99 ms |",
        "|---|---|---|---|---|---|",
        diag_row,
        "",
        "## Kernel & AwanFS Per-Step Telemetry",
        "",
        "| Case | Step | `/proc/meminfo` Cached | Dirty | `/proc/pid/io` read_bytes | rchar | syscr | `disk_reads_total` | `cache_hits` | `cache_misses` | `cache_bytes` | `volume_used_bytes` |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
        *step_rows,
        *diag_step_rows,
        "",
    ]
    report = "\n".join(lines)
    os.makedirs(os.path.dirname(os.path.abspath(a.output)), exist_ok=True)
    with open(a.output, "w", encoding="utf-8") as fh:
        fh.write(report)
    print(report, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
