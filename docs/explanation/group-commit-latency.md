# Group Commit & Tail Latency

Every S3 store has to choose when a `PUT`, `DELETE`, or `CompleteMultipartUpload` is acknowledged with HTTP `200 OK`: before bytes reach stable storage, after a dedicated per-request flush, or after a shared flush. AwanFS defaults to `--durability group` because a single-node store cannot rely on peer replicas to survive a power cut, yet syncing each request in isolation leaves most NVMe throughput on the table.

For operational configuration, see [Durability, Compaction, Scrub, and Memory Budget](../how-to/memory-and-durability.md). For full benchmark tables, see [Benchmarks](../benchmarks.md).

## How `--durability group` Works

In `group` mode, concurrent writers do not serialize behind a global write lock while copying payloads to disk:

1. **Concurrent append:** Each writer atomically reserves its 4096-byte aligned slice in the active `volume_NNNN.dat` file (`fetch_add`) and writes its needle header and payload bytes concurrently.
2. **Epoch batching:** When a writer finishes writing its needle and needs durability, it checks the current sync epoch. Any concurrent writers whose data writes finish while a sync is in flight or queued join the next epoch instead of issuing separate kernel flush calls.
3. **Volume sync before journal sync:** The epoch leader flushes the volume data (`fdatasync` on Linux, `FlushFileBuffers` on Windows), appends the corresponding 42-byte `.idx` journal records, and flushes the journal before waking all writers in that epoch to return `200 OK`.
4. **Sync failure poisoning:** If either disk flush fails, the volume enters a poisoned state, waiting and future writers receive `500`, and new writes roll over immediately to a fresh volume so un-synced data is never falsely treated as durable on a subsequent flush (`#542`).

## Comparing `group`, `strict`, and `fast`

| Mode | Flush Scope Before `200 OK` | Power-Loss Behavior | Relative Throughput & Latency |
|---|---|---|---|
| `group` (default) | One shared volume + journal sync per epoch of concurrent writers | Zero loss of acknowledged writes | Same as `strict` at `c=1`; scales across concurrent writers |
| `strict` | Dedicated volume + journal sync per individual write | Zero loss of acknowledged writes | Lower throughput and higher contention under concurrent small writes |
| `fast` | None; writes go to OS page cache and a background task syncs once per second | Up to ~1 s of acknowledged writes can be lost on power loss | Lowest tail latency; refused by `--profile production` |

A clean shutdown (`SIGTERM`, `SIGINT`, or Windows SCM `Stop`) flushes all open volumes regardless of mode.

## Why Concurrency Helps `group` Mode (Measured)

At concurrency `c=1`, only one writer is active at a time, so `group` mode pays one full disk sync per request just like `strict` mode. As concurrency increases, more requests amortize a single `fdatasync` / `FlushFileBuffers`.

Measured in [measurements/2026-12-06-multistore-s3.md](../../measurements/2026-12-06-multistore-s3.md) (run `47664674400`, Linux `warp`, 4 logical cores, medians of 2 alternating runs):

| Workload | Concurrency | Ops/s | Throughput | P50 Latency | P99 Latency |
|---|---|---:|---:|---:|---:|
| `4 KiB` PUT | `c=1` | `1,352` | `5.28 MiB/s` | `0.70 ms` | `1.53 ms` |
| `4 KiB` PUT | `c=16` | `6,608` | `25.81 MiB/s` | `2.14 ms` | `6.27 ms` |
| `4 KiB` PUT | `c=64` | `9,079` | `35.47 MiB/s` | `6.28 ms` | `18.05 ms` |
| `64 KiB` PUT | `c=1` | `908` | `56.78 MiB/s` | `1.05 ms` | `2.43 ms` |
| `64 KiB` PUT | `c=16` | `3,417` | `214 MiB/s` | `4.38 ms` | `9.42 ms` |
| `64 KiB` PUT | `c=64` | `4,197` | `262 MiB/s` | `14.23 ms` | `33.47 ms` |

Moving from `c=1` to `c=64` increases `4 KiB` PUT throughput by `6.7x` (`1,352` to `9,079 ops/s`) and `64 KiB` PUT throughput by `4.6x` (`908` to `4,197 ops/s`) without relaxing durability. In the earlier 5-run alternating comparison against MinIO on Linux (both stores syncing every PUT before `200 OK`, [measurements/ratio_2026-11-13.md](../../measurements/ratio_2026-11-13.md), run `43400978818`), AwanFS reached `156.32` vs `49.70 MiB/s` (`3.15x`) on `put_64k` at `117.0` vs `559.8 MiB` peak RSS.

### Where Competitors Lead (Honest Trade-Offs)

Group commit does not make AwanFS fastest in every cell of run `47664674400`:

- **At `c=1` or `1 MiB` PUTs:** With a single writer (`c=1`), there are no other writers to batch with. On `1 MiB` PUT at 4 cores, AwanFS measured `163 ops/s` (`c=1`) and `434 ops/s` (`c=16`), trailing HS5 (`319 ops/s` at `c=1`, `435 ops/s` at `c=16`, which batches commits up to `10 ms` by default), MinIO at `c=1` (`186 ops/s`), and unsynced VersityGW (`226 ops/s` at `c=1`, `542 ops/s` at `c=16`, which leaves `--fsync=false` by default).
- **Against unsynced single-node defaults:** Stores that skip `fsync` by default (Garage, SeaweedFS `weed mini`, and VersityGW) trade single-node crash durability for lower single-stream write latency.

## Why AwanFS Does Not Add an Artificial Batch Timer Window

A natural question for group commit is whether the epoch leader should sleep briefly (for example `100 us` to `2 ms`) before syncing so more writers join the batch. AwanFS tested this explicitly in [measurements/2026-11-27-group-commit-window.md](../../measurements/2026-11-27-group-commit-window.md) across Linux (run `45884392925`) and Windows (run `45876927099`) and rejected an artificial wait window:

- **Linux (`run 45884392925`):** Adding a `100 us` to `2 ms` (`2000 us`) delay raised batch density from `3.1-6.4` PUTs/sync up to `17.5` PUTs/sync (`2 ms`, `4 KiB`, `4` cores, `c=256`). However, on `4` cores at `c=16`, waiting `2 ms` reduced throughput by `20%` on `64 KiB` PUTs (`3,034` vs `3,777 ops/s`) and `31%` to `32%` on `4 KiB` PUTs (`4,248` / `4,179` vs `6,135 ops/s`), because the sync itself was not the bottleneck and sleeping simply stalled ready writers.
- **Windows (`run 45876927099`):** Windows uses a `15.6 ms` default scheduler timer resolution. A `Condvar::wait_timeout` for even `100 us` slept an entire `15.6 ms` tick, collapsing `c=16` throughput across every delay (`100 us` to `2 ms`) by `49%` to `85%` (`928-1,014 ops/s`, with P99 jumping to `31-62 ms`, such as `931` vs `6,173 ops/s` on `4 KiB` at `8` cores and `975` vs `1,923 ops/s` on `64 KiB` at `8` cores).

Zero-delay natural group commit lets writers batch automatically whenever an OS flush is actually in progress, without injecting artificial sleep latency on quiet queues or falling into platform timer-granularity traps.

## Related Documentation

- [Durability, Compaction, Scrub, and Memory Budget](../how-to/memory-and-durability.md): how to select `--durability` and size `--memory-budget`.
- [Benchmarks](../benchmarks.md): interactive multi-store scaling explorer and hardware comparison caveats.
- [Architecture](../architecture.md): Decision 1, Decision 16, and Decision 72 on durability modes and sync-failure poisoning.
