# Benchmarks

Measurement files keep the commands they were produced with; older reports use the pre-split `benchmarks/s3_warp/` path.

## Interactive Multi-Store Scaling Explorer

Explore committed measurements across AwanFS, MinIO, RustFS, Garage, SeaweedFS, HS5, and VersityGW from [`measurements/multistore-s3.json`](../measurements/multistore-s3.json) ([`measurements/2026-12-06-multistore-s3.md`](../measurements/2026-12-06-multistore-s3.md), run `47664674400`, `798/1008` measured cells, `210` unmeasured cells), [`measurements/2026-11-14-ci-full-matrix.md`](../measurements/2026-11-14-ci-full-matrix.md) (run `43537255399`), [`measurements/ratio_2026-11-13.md`](../measurements/ratio_2026-11-13.md) (run `43400978818`), and [`measurements/2026-12-03-558-hot-path-allocs.md`](../measurements/2026-12-03-558-hot-path-allocs.md) (run `46988022593`). Unmeasured combinations explicitly display `not measured` (#727).

<link rel="stylesheet" href="assets/bench-charts.css">
<div data-awanfs-bench-explorer></div>
<script src="assets/bench-data.js"></script>
<script src="assets/bench-charts.js"></script>

## Nightly Ratio to MinIO (Both Servers Sync Every PUT)

GitHub-hosted `ubuntu-latest`, 4 CPUs, 2026-11-13: 5 runs per server in alternating order, medians of 3 s phases ([`measurements/ratio_2026-11-13.md`](../measurements/ratio_2026-11-13.md), run `43400978818`, command inside).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-throughput-dark.svg">
  <img src="assets/bench-throughput-light.svg" alt="AwanFS vs MinIO Throughput Ratio Chart" width="100%">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/bench-memory-dark.svg">
  <img src="assets/bench-memory-light.svg" alt="AwanFS vs MinIO Peak RSS Memory Footprint Chart" width="100%">
</picture>

| Workload | Clients | AwanFS MiB/s | MinIO MiB/s | AwanFS / MinIO |
|---|---|---|---|---|
| PUT 64 KiB | 16 | 156.3 | 49.7 | 3.15x |
| GET 64 KiB | 16 | 418.6 | 229.2 | 1.83x |
| Range GET 4 KiB | 16 | 33.7 | 17.9 | 1.88x |
| Mixed 64 KiB | 16 | 294.7 | 138.1 | 2.13x |
| PUT 1 MiB | 8 | 169.0 | 155.7 | 1.08x |
| GET 1 MiB | 8 | 4,086.9 | 2,402.6 | 1.70x |

Peak RSS over the six workloads: AwanFS 117 MiB, MinIO 560 MiB (both include reclaimable pages of mapped files). One shared 4-CPU VM and short phases: these are ratios on identical hardware, not absolute numbers (#58).

The nightly full matrix adds RustFS, latency percentiles and a concurrency sweep, on both Linux and Windows runners, one 2 s run per phase ([`measurements/2026-11-14-ci-full-matrix.md`](../measurements/2026-11-14-ci-full-matrix.md)).

## Edge Footprint on ARM (`128 MiB` and `256 MiB`, 2026-11-27)

Measured on `runnervmu7lcj` (`Linux-7.0.0-1020-azure-aarch64-with-glibc2.39`, 4 CPUs) via [`benchmarks/budget_rss.py`](../benchmarks/budget_rss.py) on [`bench-edge.yml`](../.github/workflows/bench-edge.yml) ([`measurements/2026-11-27-edge-footprint.md`](../measurements/2026-11-27-edge-footprint.md), run `45902220481`, `--concurrency 64 --duration 10 --overhead 512`):

| Budget | Size | Phase | MiB/s | ops/s | P99 ms | Peak RSS MiB | RssAnon MiB | RssFile MiB | Payload cache MiB | Measured overhead above cache MiB |
|---|---|---|---|---|---|---|---|---|---|---|
| `128MiB` | `4KiB` | put | 39.34 | 10070.2 | 16.74 | 52.5 | 46.7 | 5.8 | 2.0 | 50.5 |
| `128MiB` | `4KiB` | get | 55.00 | 14078.9 | 14.86 | 53.8 | 47.8 | 6.0 | 2.0 | 51.8 |
| `128MiB` | `1MiB` | put | 248.03 | 248.0 | 487.14 | 173.0 | 164.1 | 5.8 | 48.0 | 125.0 |
| `128MiB` | `1MiB` | get | 4295.30 | 4295.3 | 27.28 | 340.8 | 74.6 | 265.3 | 48.0 | 292.8 |
| `256MiB` | `4KiB` | put | 41.44 | 10609.2 | 16.00 | 52.1 | 46.3 | 5.8 | 2.0 | 50.1 |
| `256MiB` | `4KiB` | get | 55.11 | 14109.4 | 14.83 | 53.6 | 47.7 | 6.0 | 2.0 | 51.6 |
| `256MiB` | `1MiB` | put | 254.41 | 254.4 | 480.69 | 222.5 | 213.8 | 5.8 | 96.0 | 126.5 |
| `256MiB` | `1MiB` | get | 4392.73 | 4392.7 | 27.49 | 388.8 | 122.7 | 265.4 | 96.0 | 292.8 |

## 16-Core Laptop Benchmark (2026-11-18, Durable Writes & 3-Run Spread)

Measured live on `LAPTOP-6RBIQUM5` (AMD64, 16 logical cores, 31.4 GB RAM, Windows 11; server pinned to cores `0..3` / `0x0F`, client pinned to cores `4..7` / `0xF0`), 3 alternating rounds of 30.0s per phase, reporting `median (min..max)` ([`measurements/2026-11-18-market-claims.md`](../measurements/2026-11-18-market-claims.md), GitHub Actions run `44312933524`).

- **Durability & competitor setups:** AwanFS ran in `--durability=group` (default, shared group commit sync), `--durability=strict` (per-write sync), and `--durability=fast` (NO-SYNC, ~1s background flush). MinIO (`RELEASE.2025-09-07T16-13-09Z`) ran as a 4-directory erasure set (`minio server dir1..dir4`); on Windows its `fdatasync` is a no-op for objects >4 KiB, so its PUT and mixed rows there are not durable writes and are not like for like. RustFS (`1.0.5`) ran in its single-drive release default (sync not independently probed).
- **Cold GET (`warm page cache`) and `warp` client rows:** See [Measured Highlights](../README.md#measured-highlights) in `README.md` for the 64 KiB and 1 MiB Cold GET rows and `warp` measurement status (`--cold-set-mib 32`, `--memory-budget 16MiB`).

| Workload (http client) | AwanFS `group` (default, durable) | AwanFS `strict` (per-write sync) | AwanFS `fast` (NO-SYNC) | MinIO (4-dir erasure) | RustFS (`1.0.5`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **64 KiB PUT (c=64)** | 203.8 (156.9..205.2) MiB/s<br>3260.4 (2511.1..3282.5) ops/s | 102.7 (102.1..105.9) MiB/s<br>1643.7 (1633.7..1693.8) ops/s | 242.7 (148.7..248.4) MiB/s<br>3883.6 (2379.6..3974.4) ops/s | 2.7 (2.6..2.8) MiB/s<br>43.6 (41.1..44.7) ops/s<br>(`warp`: 10.3 (9.6..10.3) MiB/s) | 8.3 (8.3..8.4) MiB/s<br>132.6 (132.5..135.2) ops/s<br>(`warp`: 17.3 (17.0..18.1) MiB/s) |
| **64 KiB GET (default cache)** | 305.8 (305.3..307.5) MiB/s<br>4892.1 (4885.6..4919.5) ops/s | 294.2 (283.5..299.7) MiB/s<br>4707.1 (4535.7..4794.6) ops/s | 300.2 (299.9..302.0) MiB/s<br>4803.3 (4797.7..4831.8) ops/s | 92.3 (77.7..93.4) MiB/s<br>1476.9 (1243.1..1494.3) ops/s<br>(`warp`: 88.7 (84.1..90.1) MiB/s) | 265.8 (261.5..271.2) MiB/s<br>4252.4 (4183.4..4339.7) ops/s<br>(`warp`: 545.6 (526.3..547.2) MiB/s) |
| **64 KiB Mixed 80/20** | 269.2 (265.4..270.7) MiB/s<br>4306.5 (4247.1..4331.6) ops/s | 263.3 (252.8..265.5) MiB/s<br>4212.4 (4045.4..4248.0) ops/s | 288.9 (286.1..294.8) MiB/s<br>4622.3 (4578.0..4717.6) ops/s | 12.2 (10.5..12.5) MiB/s<br>195.9 (168.4..200.2) ops/s<br>(`warp`: 34.0 (31.6..34.5) MiB/s) | 36.8 (36.4..38.2) MiB/s<br>588.1 (581.9..611.3) ops/s<br>(`warp`: 64.1 (62.7..65.0) MiB/s) |
| **64 KiB Range GET (4 KiB)** | 19.9 (19.8..20.0) MiB/s<br>5104.4 (5066.3..5130.1) ops/s | 19.4 (18.5..19.4) MiB/s<br>4962.6 (4748.1..4972.7) ops/s | 19.7 (19.5..19.9) MiB/s<br>5037.6 (4999.0..5082.5) ops/s | 6.1 (5.8..6.2) MiB/s<br>1559.2 (1488.1..1575.6) ops/s | 16.8 (16.7..17.1) MiB/s<br>4305.7 (4268.4..4369.0) ops/s |
| **1 MiB PUT** | 200.1 (170.4..223.7) MiB/s | 254.6 (84.5..274.3) MiB/s | 201.0 (192.6..208.7) MiB/s | 30.0 (26.9..30.2) MiB/s | 67.5 (65.2..67.6) MiB/s |
| **1 MiB GET (default cache)** | 1664.0 (1605.4..1805.7) MiB/s | 1718.3 (1647.9..1755.2) MiB/s | 1706.6 (1644.6..1766.7) MiB/s | 861.0 (775.3..864.8) MiB/s | 735.4 (689.3..738.5) MiB/s |
| **LIST 1,000 keys (`ListObjectsV2`)** | 141.5 (134.4..143.4) MiB/s<br>633.4 (601.5..642.0) ops/s | 135.8 (130.7..139.7) MiB/s<br>607.7 (585.0..625.3) ops/s | 138.6 (137.8..141.1) MiB/s<br>620.4 (616.7..631.7) ops/s | 0.5 (0.4..0.5) MiB/s<br>2.2 (2.1..2.3) ops/s<br>(`warp`: 34.5 (33.9..34.5) ops/s) | 1.4 (1.4..1.4) MiB/s<br>7.2 (7.1..7.3) ops/s<br>(`warp`: 92.7 (90.4..92.8) ops/s) |
| **HEAD 64 KiB object** | 5321.2 (5052.1..5323.9) ops/s | 5244.9 (5185.6..5256.7) ops/s | 5292.2 (5264.6..5334.3) ops/s | 1397.9 (1329.9..1426.7) ops/s | 4843.8 (4767.8..4862.0) ops/s |
| **DELETE 64 KiB object** | 4150.7 (4019.8..4362.8) ops/s | 1646.1 (1587.7..1695.5) ops/s | 4239.0 (4080.3..4245.4) ops/s | 156.1 (154.5..163.1) ops/s | 148.7 (148.3..151.3) ops/s |
| **Peak RSS (64K PUT / Cold 64K / after DELETE)** | 110.5 (109.7..111.1) MB / 60.1 (59.7..60.2) MB / 397.5 (390.7..397.7) MB | 106.0 (104.2..107.0) MB / 59.8 (59.7..60.4) MB / 317.3 (316.3..318.0) MB | 95.0 (94.9..95.2) MB / 60.1 (59.9..60.2) MB / 403.2 (402.2..406.9) MB | 609.1 (589.4..616.3) MB / 624.8 (608.7..637.0) MB / 1097.9 (1071.6..1178.0) MB | 109.6 (108.6..109.7) MB / 152.8 (152.7..153.1) MB / 167.0 (166.0..167.2) MB |

Not measured in [`measurements/2026-11-18-market-claims.md`](../measurements/2026-11-18-market-claims.md): Cold GET dataset exceeding host RAM (`>31.4 GB`: `not measured`), 1 MiB Mixed (`not measured`), 1 GiB / 10 GiB multipart (`not measured`), `C=128` concurrency sweep (`not measured`), `--profile community` 800 KiB compressible documents (`not measured`), and Garage / SeaweedFS / HS5 (`not measured`). See the full report (including P50/P99 latency spreads, disk used, server CPU time, and `/_awanfs/metrics` cold-read cache hit/miss verification) in [`measurements/2026-11-18-market-claims.md`](../measurements/2026-11-18-market-claims.md).

## Running Benchmarks Locally

Run the default AwanFS vs MinIO benchmark or AwanFS-only suite:

```bash
python benchmarks/bench.py                 # AwanFS vs MinIO, report in measurements/
python benchmarks/bench.py --awanfs-only   # no MinIO needed
```

See [`benchmarks/README.md`](../benchmarks/README.md) for what it measures and how to read it.

[`benchmarks/run_warp_benchmark.py`](../benchmarks/run_warp_benchmark.py) drives `AwanFS`, MinIO, and RustFS comparisons (`--sizes`, `--concurrent`, `--duration`, `--runs`, `--rss-ceiling-mib`, `--output` are flags of that benchmark script, not `awanfs`):

```bash
python benchmarks/run_warp_benchmark.py --sizes 64KiB,1MiB,1GiB,10GiB --concurrent 64 --duration 3s --output measurements/s3_warp_minio_vs_awan.md
```
