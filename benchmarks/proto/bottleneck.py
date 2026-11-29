"""EXPERIMENT (#322, not merged): where does AwanFS stop, with a fast client (warp) and the
server pinned to whole physical cores?

    python benchmarks/proto/bottleneck.py --server <awanfs> --warp <warp> --out <dir>
        [--configs phys1,phys2,phys4,phys4_1t,phys4_client2] [--workloads put-group,put-fast,get]
        [--duration 20] [--concurrency 64] [--profile]

Each config names the server's physical cores and the client's (cpu_topology.py groups).
Each workload starts a fresh server, runs warp for --duration seconds, and records warp's
obj/s, the server's CPU (percent of one logical CPU) over the run, and with --profile (Linux)
an on-CPU perf profile and an off-CPU profile of the server for 10 s in the middle.
"""
import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))
import cpu_topology  # noqa: E402

KEY, SECRET = "benchkey", "benchsecret-0123456789"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def spawn_pinned(argv, cpus, env, log):
    """Starts argv pinned to `cpus` from its first instruction, so thread pools size to them."""
    if sys.platform.startswith("linux"):
        return subprocess.Popen(["taskset", "-c", ",".join(map(str, cpus))] + argv, env=env, stdout=log, stderr=subprocess.STDOUT)
    import psutil
    me = psutil.Process()
    saved = me.cpu_affinity()
    me.cpu_affinity(cpus)
    try:
        proc = subprocess.Popen(argv, env=env, stdout=log, stderr=subprocess.STDOUT)
    finally:
        me.cpu_affinity(saved)
    psutil.Process(proc.pid).cpu_affinity(cpus)
    return proc


def wait_port(port, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.3).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"server did not listen on {port}")


def cpu_seconds(pid):
    import psutil
    t = psutil.Process(pid).cpu_times()
    return t.user + t.system


def configs(groups):
    n = len(groups)
    half = n // 2
    client = [c for g in groups[half:] for c in g]
    out = {}
    for k in (1, 2, 4, 8):
        if k <= half:
            out[f"phys{k}"] = ([c for g in groups[:k] for c in g], client)
    if half >= 4:
        out["phys4_1t"] = ([g[0] for g in groups[:4]], client)
        out["phys4_client2"] = ([c for g in groups[:4] for c in g], [c for g in groups[n - 2:] for c in g])
    return out


def profile(pid, out_prefix, seconds):
    """Linux: on-CPU samples with perf and off-CPU stacks with bcc's offcputime."""
    procs = []
    if shutil.which("perf"):
        procs.append(subprocess.Popen(["sudo", "perf", "record", "-F", "999", "-g", "-p", str(pid), "-o", out_prefix + ".perf.data", "--", "sleep", str(seconds)],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    off = shutil.which("offcputime-bpfcc") or shutil.which("offcputime")
    if off:
        f = open(out_prefix + ".offcpu.folded", "w")
        procs.append(subprocess.Popen(["sudo", off, "-df", "-p", str(pid), str(seconds)], stdout=f, stderr=subprocess.DEVNULL))
    for p in procs:
        p.wait()


def run_one(a, name, server_cpus, client_cpus, workload, out_dir):
    data = tempfile.mkdtemp(prefix="bneck_", dir=a.data_root)
    port = free_port()
    durability = "fast" if workload == "put-fast" else "group"
    env = dict(os.environ, AWANFS_ACCESS_KEY=KEY, AWANFS_SECRET_KEY=SECRET, AWANFS_LOG="off")
    slog = open(os.path.join(out_dir, f"{name}_{workload}_server.log"), "wb")
    server = spawn_pinned([a.server, "--port", str(port), "--data-dir", data, "--durability", durability], server_cpus, env, slog)
    try:
        wait_port(port)
        op = "get" if workload == "get" else "put"
        argv = [a.warp, op, "--host", f"127.0.0.1:{port}", "--access-key", KEY, "--secret-key", SECRET,
                "--obj.size", "4KiB", "--concurrent", str(a.concurrency), "--duration", f"{a.duration}s",
                "--bucket", "warp-bench", "--noclear"]
        if op == "get":
            argv += ["--objects", "5000"]
        wlog_path = os.path.join(out_dir, f"{name}_{workload}_warp.txt")
        wlog = open(wlog_path, "wb")
        before_cpu, before_t = cpu_seconds(server.pid), time.time()
        warp = spawn_pinned(argv, client_cpus, dict(os.environ), wlog)
        if a.profile:
            # warp's GET prepares its objects first; start the profile once load is steady.
            time.sleep(min(a.duration / 2, 8) + (15 if op == "get" else 0))
            profile(server.pid, os.path.join(out_dir, f"{name}_{workload}"), 10)
        warp.wait(timeout=a.duration * 4 + 300)
        cpu = (cpu_seconds(server.pid) - before_cpu) / (time.time() - before_t) * 100
        wlog.close()
        text = open(wlog_path, encoding="utf-8", errors="replace").read()
        # warp prints "* Average: 123.45 MiB/s, 31602.11 obj/s" for the operation it measured.
        m = re.findall(r"Average:\s*([\d.]+)\s*MiB/s,\s*([\d.]+)\s*obj/s", text)
        objs = float(m[-1][1]) if m else None
        return {"config": name, "workload": workload, "server_cpus": server_cpus, "client_cpus": client_cpus,
                "obj_s": objs, "server_cpu_pct": round(cpu, 1), "warp_exit": warp.returncode}
    finally:
        server.terminate()
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.kill()
        slog.close()
        shutil.rmtree(data, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--warp", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--data-root", default=tempfile.gettempdir())
    ap.add_argument("--configs", default="")
    ap.add_argument("--workloads", default="put-group,put-fast,get")
    ap.add_argument("--duration", type=int, default=20)
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--profile", action="store_true")
    ap.add_argument("--groups", default="", help="JSON sibling groups to use instead of this machine's")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    groups = json.loads(a.groups) if a.groups else cpu_topology.groups()
    print("physical cores (logical CPUs each):", groups, flush=True)
    all_cfgs = configs(groups)
    names = [c for c in a.configs.split(",") if c] or list(all_cfgs)
    rows = []
    for name in names:
        server_cpus, client_cpus = all_cfgs[name]
        for w in [w for w in a.workloads.split(",") if w]:
            r = run_one(a, name, server_cpus, client_cpus, w, a.out)
            print(json.dumps(r), flush=True)
            rows.append(r)
    lines = ["| Config | Server CPUs | Client CPUs | Workload | warp obj/s | Server CPU % |", "|---|---|---|---|---|---|"]
    for r in rows:
        lines.append(f"| {r['config']} | {r['server_cpus']} | {r['client_cpus']} | {r['workload']} | "
                     f"{r['obj_s'] if r['obj_s'] is not None else 'not measured'} | {r['server_cpu_pct']} |")
    report = "\n".join(lines) + "\n"
    open(os.path.join(a.out, "bottleneck.md"), "w").write(report)
    print(report)


if __name__ == "__main__":
    main()
