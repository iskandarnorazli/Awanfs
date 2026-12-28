# Scope & Design Non-Goals

AwanFS is designed as a focused, single-node S3-compatible object store built for predictable tail latency, bounded memory (`--memory-budget`), and minimal deployment weight. Choosing what not to build is what keeps its operational surface and footprint small.

In [measurements/2026-12-06-dx-first-object-quickstart.md](../../measurements/2026-12-06-dx-first-object-quickstart.md) (run `47694190287`), AwanFS shipped as a `12.4 MiB` (`13,047,608 B`) Linux static binary, a `10.4 MiB` (`10,889,216 B`) Windows binary, and a `13.4 MiB` (`14,068,643 B`) distroless Linux container image with no garbage-collected runtime, embedded C++ database, or bundled web UI.

## Why Single-Node First

Multi-node storage systems embed consensus engines, distributed metadata state, cross-node gossip, and erasure repair loops directly into their hot path. For deployments running on a single server, workstation, CI runner, edge host, or NVMe appliance with OS-level RAID/ZFS and filesystem snapshots, that distributed machinery adds memory overhead, binary complexity, and operational failure modes without providing extra resilience on one machine.

AwanFS deliberately separates single-node storage durability from cluster availability:

- **Single-node & multi-drive reliability today:** Crash recovery via `AWN3` volumes and `.idx` journals handles process kills and power loss on a single disk, RAID/ZFS array, or multi-drive `--pool-dirs` JBOD pool with hybrid Reed-Solomon erasure coding ([`#27`](https://github.com/iskandarnorazli/Awanfs/issues/27)), paired with snapshot-based backups ([Backup & Restore](../how-to/backup.md)) and forward wall-clock jump protection (`#800`).
- **Multi-node clustering kept off the single-node critical path:** Cross-node Raft membership, per-partition `AWN3` volumes and `.rlog` replication, mTLS SPIFFE peer auth, and failover routing ([Phase 4 clustering](https://github.com/iskandarnorazli/Awanfs/issues/799), [`#897`](https://github.com/iskandarnorazli/Awanfs/issues/897), Decision 64 in [Architecture](../architecture.md)) are gated behind the opt-in `--features cluster` Cargo feature so default single-node release binaries pay zero distributed coordination or dependency costs.

## Concrete Non-Goals

AwanFS excludes several classes of features either permanently (out of scope by owner decision) or from the core single-node engine. The full feature-by-feature status matrix lives in [S3 Compatibility](../s3-compatibility.md).

### No Built-In Web Console

AwanFS does not ship an embedded admin web UI. Embedded consoles expand the HTTP attack surface, inflate binary and container sizes, and duplicate dashboards operators already run. Instead, AwanFS exposes:

- `/_awanfs/health/live` and `/_awanfs/health/ready` for load balancers and orchestrators
- `/_awanfs/metrics` in Prometheus exposition format alongside pre-built Grafana dashboard and alert rules
- Structured JSON request logs, `--access-log`, and OpenTelemetry OTLP traces
- Standard `aws` CLI and S3 SDKs for bucket and object administration

### Decided Out-of-Scope S3 and Vendor APIs

In [S3 Compatibility](../s3-compatibility.md), 10 API groups are explicitly out of scope by recorded decision so unsupported calls fail cleanly with `501 NotImplemented` or documented rejection rather than silently succeeding or dragging in cloud-control-plane subsystems:

- **Legacy AWS Signature v2 (SigV2):** Only SigV4 header and `aws-chunked` payload authentication are supported.
- **Missing `Content-Length` over `botocore`/`urllib3`:** Unsendable by standard Python clients; kept out of scope.
- **Ceph RGW-specific extensions:** RGW usage headers, unordered listings, multi-tenant RGW prefixes, and BitTorrent responses.
- **Storage classes and Glacier transitions:** Objects live on one local volume tier; lifecycle rules cover expiration and incomplete multipart abort, not `Transition` or `RestoreObject`.
- **Conflicting Mint assertions:** Upstream MinIO Mint tests whose assertions disagree with AWS S3 documentation and `ceph s3-tests`.
- **MinIO-specific APIs:** `mc admin` endpoints, MinIO-only health probes, and `x-minio-*` extensions.
- **S3 Select SQL pushdown (`SelectObjectContent`):** Analytical queries run in client engines like DuckDB or Polars over `GetObject` / `Range` reads ([Clients & SDKs](../clients.md)) rather than embedding an SQL engine inside the object server.
- **Bucket event notifications (`Put/Get/Delete/ListenBucketNotification`):** External notification pipelines are out of scope.
- **Bucket replication configuration (`Put/Get/DeleteBucketReplication`):** Cross-region asynchronous replication configuration is out of scope.

In [S3 Compatibility](../s3-compatibility.md), single-node multi-drive JBOD/EC (`--pool-dirs`, `#27`), static website hosting (`?website` CRUD `#801` + opt-in `--website-listen` `#904`), buffered bucket access log delivery (`#802`), external commit/security audit sinks (`#870`, `#901`), per-bucket durability (`#359`), forward wall-clock jump freeze (`#800`), and opt-in multi-node clustering (`--features cluster`, `#799`, `#897`) are implemented. Default prebuilt release binaries stay single-node focused so single-host deployments do not carry cluster dependencies.

## Choosing AwanFS vs Alternatives

| Need | Better Fit | Why |
|---|---|---|
| Single-node S3 with synced `PUT`s, predictable latency, low RAM (`--memory-budget`), and a `12.4 MiB` binary | AwanFS | Direct WORM volumes, group commit, and flat columnar metadata avoid multi-daemon or JVM/Go heap overhead |
| Multi-node high availability across hosts or racks | AwanFS (`--features cluster`), MinIO, Garage, SeaweedFS, or RustFS | AwanFS single-node `--pool-dirs` EC survives local drive failures in default binaries, while 3-node Raft quorum replication (`#799`, `#897`) is available via `--cluster` when compiled with `--features cluster` |
| Embedded admin web UI or S3 Select / storage-class tiering | MinIO, RustFS, or cloud S3 | AwanFS keeps those subsystems out of the server binary |

If you are evaluating a move from another store, the migration guides document exact API and workflow differences:

- [Migrate from MinIO](../migrate-from-minio.md)
- [Migrate from Garage, SeaweedFS & RustFS](../migrate-from-s3-stores.md)
- [Migrate from Cloud S3 (AWS S3, R2, B2, Spaces, Wasabi)](../migrate-from-cloud-s3.md)
- [S3 Compatibility](../s3-compatibility.md)
