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

## Running Benchmarks Locally

Run the default AwanFS vs MinIO benchmark or AwanFS-only suite:

```bash norun: benchmark suite requires MinIO/warp and writes to measurements/
python benchmarks/bench.py                 # AwanFS vs MinIO, report in measurements/
python benchmarks/bench.py --awanfs-only   # no MinIO needed
```

See [`benchmarks/README.md`](../benchmarks/README.md) for what it measures and how to read it.

[`benchmarks/run_warp_benchmark.py`](../benchmarks/run_warp_benchmark.py) drives `AwanFS`, MinIO, and RustFS comparisons (`--sizes`, `--concurrent`, `--duration`, `--runs`, `--rss-ceiling-mib`, `--output` are flags of that benchmark script, not `awanfs`):

```bash norun: benchmark suite requires MinIO, RustFS, warp, and multi-GiB write to measurements/
python benchmarks/run_warp_benchmark.py --sizes 64KiB,1MiB,1GiB,10GiB --concurrent 64 --duration 3s --output measurements/s3_warp_minio_vs_awan.md
```
