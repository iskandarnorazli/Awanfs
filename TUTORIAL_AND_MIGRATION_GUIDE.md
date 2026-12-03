# S3 Storage Server (`awanfs`): Tutorial & Migration Guide

This guide moved into [`docs/`](docs/):

- [Quickstart, Operations Surface, and Testing](docs/quickstart.md): building from source, starting `awanfs`, verifying with `aws`, supported S3 operations, and running the test suite.
- [Configuration](docs/configuration.md) and [Settings reference](FEATURES.md#settings): CLI flags, environment variables, durability modes, TLS, IAM policies ([`deploy/awanfs.example.toml`](deploy/awanfs.example.toml)), and memory budget.
- [Operations](docs/operations.md): Docker, `systemd`, graceful shutdown, health/metrics/logging/tracing, SSE key files and rotation, and storage internals.
- [Benchmarks](docs/benchmarks.md): nightly MinIO ratio, edge RSS footprint, 16-core comparison, and running benchmarks locally.
- [Clients, SDKs, and Migration](docs/clients.md): Python (`boto3`, Polars, DuckDB), JS/TS, Go, Rust, `aws` CLI, `s5cmd`, and migrating with `rclone`.
- [API Specification](API_SPECIFICATION.md) and [Feature Registry](FEATURES.md): implemented S3 surface and conformance tracking.
