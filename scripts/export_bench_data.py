"""Export committed benchmark measurements into docs/assets/bench-data.js (#728).

Reads only committed measurement files under measurements/ so every plotted
value traces programmatically to a file and CI run ID (zero hand-typed data).

    python3 scripts/export_bench_data.py
"""
import argparse
import json
import os
from pathlib import Path
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_OUT = os.path.join(ROOT, "docs", "assets", "bench-data.js")
REPO_RUNS_URL = "https://github.com/iskandarnorazli/Awanfs/actions/runs"

STORE_COLORS = {
    "AwanFS": {"light": "#0284c7", "dark": "#38bdf8", "dash": ""},
    "MinIO": {"light": "#dc2626", "dark": "#f87171", "dash": "8 4"},
    "RustFS": {"light": "#b45309", "dark": "#fbbf24", "dash": "4 3"},
    "HS5": {"light": "#7c3aed", "dark": "#a78bfa", "dash": "10 3 2 3"},
    "Garage": {"light": "#047857", "dark": "#34d399", "dash": "2 3"},
    "SeaweedFS": {"light": "#db2777", "dark": "#f472b6", "dash": "6 2 2 2"},
    "VersityGW": {"light": "#475569", "dark": "#94a3b8", "dash": "12 4"},
}


def _strip_md(text):
    text = text.strip()
    text = re.sub(r"\*\*(.*?)\*\*", r"\1", text)
    text = re.sub(r"`([^`]*)`", r"\1", text)
    return text.strip()


def _parse_num(cell):
    cleaned = _strip_md(cell).replace(",", "").rstrip("%")
    return float(cleaned)


def _extract_run_id(text, fallback_label):
    m = re.search(r"actions/runs/(\d+)", text)
    if m:
        return m.group(1)
    m = re.search(r"\brun\s+`?(\d+)`?", text, re.IGNORECASE)
    if m:
        return m.group(1)
    raise ValueError(f"Could not extract CI run ID from {fallback_label}")


def _parse_multistore(root):
    root_path = Path(root)
    primary_path = root_path / "measurements" / "multistore-s3.json"
    if not primary_path.is_file():
        raise FileNotFoundError(f"Missing required multistore file: {primary_path}")
    extra_paths = sorted((root_path / "measurements").glob("multistore-s3-*.json"))
    files = [primary_path] + extra_paths

    sources = {}
    stores = []
    seen_stores = set()
    merged_records = {}

    for path in files:
        rel_path = f"measurements/{path.name}"
        with open(path, encoding="utf-8") as fh:
            raw = json.load(fh)

        file_run_id = str(raw["run_id"]).split(",")[0].strip()
        machine = raw.get("machine", {})
        machine_label = (
            f"{machine.get('hostname', 'linux')} "
            f"({machine.get('logical_cores', 4)} CPUs, {machine.get('cpu_model', 'x86_64')})"
        )
        base_description = (
            raw.get("description")
            or "7-store single-node matrix (warp, 2 alternating runs, median, defaults only)"
        )
        generated_utc = raw.get("generated_utc", "")

        def _ensure_source(single_run_id):
            sid = f"multistore-{single_run_id}" if path == primary_path else f"{path.stem}-{single_run_id}"
            existing_src = sources.get(sid)
            if existing_src is not None and existing_src["source_file"] != rel_path:
                sid = f"{path.stem}-{single_run_id}"
            if sid not in sources:
                sources[sid] = {
                    "source_file": rel_path,
                    "run_id": single_run_id,
                    "run_url": f"{REPO_RUNS_URL}/{single_run_id}",
                    "machine": machine_label,
                    "generated_utc": generated_utc,
                    "description": base_description,
                }
            return sid

        for meta in raw.get("stores_metadata", []):
            sid = meta["store"]
            if sid in seen_stores:
                continue
            seen_stores.add(sid)
            palette = STORE_COLORS.get(sid, {"light": "#334155", "dark": "#cbd5e1", "dash": ""})
            stores.append({
                "id": sid,
                "version": meta.get("version", ""),
                "default_durability": meta.get("default_durability", ""),
                "put_waits_for_sync": bool(meta.get("put_waits_for_sync", False)),
                "put_waits_for_sync_label": meta.get("put_waits_for_sync_label", ""),
                "notes": meta.get("notes", ""),
                "color_light": palette["light"],
                "color_dark": palette["dark"],
                "dash": palette["dash"],
            })

        recs_list = raw.get("records", [])
        if not recs_list:
            _ensure_source(file_run_id)
        for rec in recs_list:
            measured = rec.get("status") == "measured"
            cores_val = int(rec["cores"])
            conc_val = int(rec["concurrency"])
            rec_run_id = str(rec.get("run_id") or raw["run_id"]).split(",")[0].strip()
            source_id = _ensure_source(rec_run_id)
            normalized = {
                "store": rec["store"],
                "op": rec["op"],
                "size": rec["size"],
                "cores": cores_val,
                "concurrency": conc_val,
                "status": "measured" if measured else "not_measured",
                "reason": "" if measured else (rec.get("reason") or "not measured in this slice"),
                "mib_per_sec": rec.get("mib_per_sec") if measured else None,
                "ops_per_sec": rec.get("ops_per_sec") if measured else None,
                "p50_ms": rec.get("p50_ms") if measured else None,
                "p99_ms": rec.get("p99_ms") if measured else None,
                "cpu_pct": rec.get("cpu_pct") if measured else None,
                "source_id": source_id,
                "run_id": rec_run_id,
                "source_file": rel_path,
                "workload_note": "",
            }
            key = (normalized["op"], normalized["size"], cores_val, conc_val, normalized["store"])
            existing = merged_records.get(key)
            if existing is None or (normalized["status"] == "measured"):
                merged_records[key] = normalized

    return sources, stores, list(merged_records.values())


def _parse_ratio_md(root):
    rel_path = "measurements/ratio_2026-11-13.md"
    full_path = os.path.join(root, rel_path)
    with open(full_path, encoding="utf-8") as fh:
        text = fh.read()

    run_id = _extract_run_id(text, rel_path)
    source_id = f"ratio-{run_id}"
    m_mach = re.search(r"Machine:\s*([^\n]+)", text)
    machine = m_mach.group(1).strip() if m_mach else "4-CPU Linux"

    sources = {
        source_id: {
            "source_file": rel_path,
            "run_id": run_id,
            "run_url": f"{REPO_RUNS_URL}/{run_id}",
            "machine": machine,
            "description": "4-CPU Linux 5-run alternating medians (both AwanFS and MinIO sync every PUT)",
        }
    }

    workload_spec = {
        "put_64k": ("PUT", "64KiB", 16, "PUT 64 KiB (16 connections, synced)"),
        "get_64k": ("GET", "64KiB", 16, "GET 64 KiB (16 connections)"),
        "range_get_4k": ("Range GET", "4KiB", 16, "Range GET 4 KiB on 64 KiB object (16 connections)"),
        "mixed_64k": ("Mixed", "64KiB", 16, "Mixed 64 KiB (16 connections)"),
        "put_1m": ("PUT", "1MiB", 8, "PUT 1 MiB (8 connections, synced)"),
        "get_1m": ("GET", "1MiB", 8, "GET 1 MiB (8 connections)"),
    }

    hero_ratio_bars = []
    records = []

    for line in text.splitlines():
        if not line.startswith("|"):
            continue
        parts = [_strip_md(p) for p in line.strip().strip("|").split("|")]
        if len(parts) < 5:
            continue
        wl = parts[0]
        if wl not in workload_spec:
            continue
        awan_mib = _parse_num(parts[1])
        minio_mib = _parse_num(parts[2])
        ratio = _parse_num(parts[3])
        op, size, conc, label = workload_spec[wl]
        hero_ratio_bars.append({
            "workload": wl,
            "label": label,
            "op": op,
            "size": size,
            "concurrency": conc,
            "cores": 4,
            "awanfs_mib_s": awan_mib,
            "minio_mib_s": minio_mib,
            "ratio": ratio,
            "run_id": run_id,
            "source_file": rel_path,
        })
        # Add Mixed, Range GET, and c=8 PUT/GET records (avoid colliding with multistore c=16 PUT/GET)
        if wl in ("range_get_4k", "mixed_64k", "put_1m", "get_1m"):
            note = "4 KiB range on 64 KiB object" if wl == "range_get_4k" else ""
            for store, val in (("AwanFS", awan_mib), ("MinIO", minio_mib)):
                records.append({
                    "store": store,
                    "op": op,
                    "size": size,
                    "cores": 4,
                    "concurrency": conc,
                    "status": "measured",
                    "reason": "",
                    "mib_per_sec": val,
                    "ops_per_sec": None,
                    "p50_ms": None,
                    "p99_ms": None,
                    "cpu_pct": None,
                    "source_id": source_id,
                    "run_id": run_id,
                    "source_file": rel_path,
                    "workload_note": note,
                })

    return sources, records, hero_ratio_bars


def _map_ci_store(engine_text):
    low = engine_text.lower()
    if "s3 storage server" in low or "awanfs" in low:
        return "AwanFS"
    if "minio" in low:
        return "MinIO"
    if "rustfs" in low:
        return "RustFS"
    return None


def _parse_ci_full_matrix_md(root):
    rel_path = "measurements/2026-11-14-ci-full-matrix.md"
    full_path = os.path.join(root, rel_path)
    with open(full_path, encoding="utf-8") as fh:
        text = fh.read()

    run_id = _extract_run_id(text, rel_path)
    source_id = f"ci-full-{run_id}"
    sources = {
        source_id: {
            "source_file": rel_path,
            "run_id": run_id,
            "run_url": f"{REPO_RUNS_URL}/{run_id}",
            "machine": "ubuntu-latest (AMD EPYC 9V74, 4 CPUs, Linux)",
            "description": "4-CPU Linux matrix + concurrency sweep (C=8, 32, 64, 128) for AwanFS, MinIO, RustFS",
        }
    }

    # Restrict to ## ubuntu-latest section
    m_ubu = re.search(r"## ubuntu-latest\s+(.*?)(?=\n## windows-latest|\Z)", text, re.DOTALL)
    if not m_ubu:
        raise ValueError(f"Missing ubuntu-latest section in {rel_path}")
    ubu = m_ubu.group(1)

    records = []
    in_sweep = False
    for line in ubu.splitlines():
        if "Concurrency Scaling Sweep" in line:
            in_sweep = True
            continue
        if not line.startswith("|"):
            continue
        parts = [_strip_md(p) for p in line.strip().strip("|").split("|")]
        if len(parts) < 8:
            continue
        first = parts[0]
        if first in ("Workload", "Concurrency (Workers)", ":---"):
            continue
        store = _map_ci_store(parts[1])
        if not store:
            continue

        if in_sweep:
            m_c = re.match(r"C\s*=\s*(\d+)", first)
            if not m_c:
                continue
            conc = int(m_c.group(1))
            op_name, size_name, note = "Mixed", "64KiB", "80% GET / 20% PUT sweep"
        elif first.startswith("64 KiB Range GET"):
            conc = 64
            op_name, size_name, note = "Range GET", "64KiB", "4 KiB range (bytes=0-4095) on 64 KiB object"
        elif first.startswith("1 MiB Mixed"):
            conc = 64
            op_name, size_name, note = "Mixed", "1MiB", "80% GET / 20% PUT"
        else:
            continue

        mib = _parse_num(parts[2])
        ops = _parse_num(parts[3])
        p50 = _parse_num(parts[4])
        p99 = _parse_num(parts[6])

        records.append({
            "store": store,
            "op": op_name,
            "size": size_name,
            "cores": 4,
            "concurrency": conc,
            "status": "measured",
            "reason": "",
            "mib_per_sec": mib,
            "ops_per_sec": ops,
            "p50_ms": p50,
            "p99_ms": p99,
            "cpu_pct": None,
            "source_id": source_id,
            "run_id": run_id,
            "source_file": rel_path,
            "workload_note": note,
        })

    return sources, records


def _parse_allocs_c256_md(root):
    rel_path = "measurements/2026-12-03-558-hot-path-allocs.md"
    full_path = os.path.join(root, rel_path)
    with open(full_path, encoding="utf-8") as fh:
        text = fh.read()

    run_id = _extract_run_id(text, rel_path)
    source_id = f"allocs-{run_id}"
    sources = {
        source_id: {
            "source_file": rel_path,
            "run_id": run_id,
            "run_url": f"{REPO_RUNS_URL}/{run_id}",
            "machine": "ubuntu-latest (runnervm3lb7s, AMD EPYC 9V45, 4 CPUs, Linux)",
            "description": "AwanFS-only C=256 4 KiB sweep on Linux (Build A, merged to main)",
        }
    }

    m_ubu = re.search(r"## Ubuntu\s*\([^\n]*\)(.*?)(?=\n## Windows|\Z)", text, re.DOTALL)
    if not m_ubu:
        raise ValueError(f"Missing Ubuntu section in {rel_path}")
    ubu = m_ubu.group(1)

    pat_map = {"seq-write": "PUT", "seq-read": "GET"}
    records = []
    for line in ubu.splitlines():
        if not line.startswith("|"):
            continue
        parts = [_strip_md(p) for p in line.strip().strip("|").split("|")]
        if len(parts) < 11:
            continue
        pat = parts[0]
        if pat not in pat_map:
            continue
        conc = int(_parse_num(parts[3]))
        if conc != 256:
            continue
        cores = int(_parse_num(parts[2]))
        ops = _parse_num(parts[4])
        # Exact unit conversion: 4 KiB = 4096 bytes, 1 MiB = 1048576 bytes
        mib = round(ops * 4096.0 / 1048576.0, 4)
        p99 = _parse_num(parts[7])
        cpu_pct = _parse_num(parts[9])
        records.append({
            "store": "AwanFS",
            "op": pat_map[pat],
            "size": "4KiB",
            "cores": cores,
            "concurrency": 256,
            "status": "measured",
            "reason": "",
            "mib_per_sec": mib,
            "ops_per_sec": ops,
            "p50_ms": None,
            "p99_ms": p99,
            "cpu_pct": cpu_pct,
            "source_id": source_id,
            "run_id": run_id,
            "source_file": rel_path,
            "workload_note": "AwanFS C=256 Linux sweep (competitors not measured at C=256 in #727)",
        })

    return sources, records


def _parse_edge_footprint_md(root):
    rel_path = "measurements/2026-11-27-edge-footprint.md"
    full_path = os.path.join(root, rel_path)
    with open(full_path, encoding="utf-8") as fh:
        text = fh.read()
    run_id = _extract_run_id(text, rel_path)
    rows = []
    for line in text.splitlines():
        if not line.startswith("|"):
            continue
        parts = [_strip_md(p) for p in line.strip().strip("|").split("|")]
        if len(parts) < 11 or parts[0] in ("Budget", "---"):
            continue
        rows.append({
            "budget": parts[0],
            "size": parts[1],
            "phase": parts[2],
            "mib_s": _parse_num(parts[3]),
            "ops_s": _parse_num(parts[4]),
            "p99_ms": _parse_num(parts[5]),
            "peak_rss_mib": _parse_num(parts[6]),
            "run_id": run_id,
            "source_file": rel_path,
        })
    return rows


def _size_bytes(label):
    m = re.match(r"^\s*(\d+(?:\.\d+)?)\s*([KMGTP]i?B|B)\s*$", str(label), re.IGNORECASE)
    if not m:
        return (1, 0, str(label))
    num = float(m.group(1))
    unit = m.group(2).lower()
    mult = {
        "b": 1,
        "kb": 1000,
        "kib": 1024,
        "mb": 1000**2,
        "mib": 1024**2,
        "gb": 1000**3,
        "gib": 1024**3,
        "tb": 1000**4,
        "tib": 1024**4,
    }.get(unit, 1)
    return (0, int(num * mult), str(label))


def _ordered_dimensions(records):
    base_ops = ["PUT", "GET", "Mixed", "Range GET"]
    extra_ops = sorted({r["op"] for r in records if r["op"] not in base_ops})
    base_sizes = {"4KiB", "16KiB", "64KiB", "1MiB", "16MiB", "64MiB", "256MiB", "1GiB"}
    all_sizes = sorted(base_sizes | {r["size"] for r in records}, key=_size_bytes)
    all_concs = sorted({1, 8, 16, 32, 64, 128, 256} | {int(r["concurrency"]) for r in records})
    all_cores = sorted({1, 2, 4} | {int(r["cores"]) for r in records})
    return {
        "ops": base_ops + extra_ops,
        "sizes": all_sizes,
        "concurrencies": all_concs,
        "cores": all_cores,
    }


def build_dataset(root=ROOT):
    ms_sources, stores, ms_records = _parse_multistore(root)
    ratio_sources, ratio_records, hero_ratio_bars = _parse_ratio_md(root)
    ci_sources, ci_records = _parse_ci_full_matrix_md(root)
    alloc_sources, alloc_records = _parse_allocs_c256_md(root)
    edge_rows = _parse_edge_footprint_md(root)

    sources = {}
    sources.update(ms_sources)
    sources.update(ratio_sources)
    sources.update(ci_sources)
    sources.update(alloc_sources)

    ms_unmeasured = [r for r in ms_records if r["status"] != "measured"]
    ms_measured = [r for r in ms_records if r["status"] == "measured"]
    records = ms_unmeasured + ratio_records + ci_records + alloc_records + ms_measured

    return {
        "schema_version": 1,
        "dimensions": _ordered_dimensions(records),
        "stores": stores,
        "sources": sources,
        "records": records,
        "hero_ratio_bars": hero_ratio_bars,
        "hero_edge_footprint": edge_rows,
    }


def render_js(dataset):
    body = json.dumps(dataset, indent=2, sort_keys=False)
    return (
        "// Auto-generated by scripts/export_bench_data.py from committed measurements/ files.\n"
        "// Do not hand-edit numbers; regenerate with: python3 scripts/export_bench_data.py\n"
        f"window.AWANFS_BENCH_DATA = {body};\n"
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("out_path", nargs="?", default=DEFAULT_OUT, help="Output JS path")
    ap.add_argument("--check", action="store_true", help="Verify output matches committed file without writing")
    args = ap.parse_args(argv)

    out_path = args.out_path
    dataset = build_dataset(ROOT)
    js_text = render_js(dataset)
    measured = sum(1 for r in dataset["records"] if r["status"] == "measured")
    unmeasured = sum(1 for r in dataset["records"] if r["status"] != "measured")

    if args.check:
        if not os.path.isfile(out_path):
            print(f"OUT OF DATE: {out_path} is missing", file=sys.stderr)
            return 1
        with open(out_path, encoding="utf-8") as fh:
            actual = fh.read()
        if actual != js_text:
            print(f"OUT OF DATE: {out_path} differs from exporter output; run python3 scripts/export_bench_data.py", file=sys.stderr)
            return 1
        print(f"OK: {out_path} matches exporter ({len(dataset['records'])} records: {measured} measured, {unmeasured} not_measured)")
        return 0

    parent = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(parent, exist_ok=True)
    with open(out_path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(js_text)
    print(f"Exported {len(dataset['records'])} records ({measured} measured, {unmeasured} not_measured) to {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
