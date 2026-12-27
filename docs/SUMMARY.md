# Summary

[Overview](readme.md)

# Tutorial

- [Tutorial: First Secured Server](tutorial.md)
- [Quickstart & Testing](quickstart.md)
- [Clients & SDKs](clients.md)

# How-to Guides

- [Configure TLS and Client Certificates (mTLS)](how-to/tls.md)
- [Encryption Setup and Key Rotation](how-to/encryption.md)
- [Hybrid Post-Quantum TLS 1.3 and WORM Notary Receipts](how-to/post-quantum-tls-and-notary.md)
- [Configure Bucket Lifecycle Rules](how-to/lifecycle.md)
- [Run as a System Service (systemd & Windows Service)](how-to/services.md)
- [Run in Docker and Monitor (Prometheus, Grafana, Logs, Traces)](how-to/docker-and-monitoring.md)
- [Durability, Compaction, Scrub, and Memory Budget](how-to/memory-and-durability.md)
- [Upgrade and Roll Back](how-to/upgrade.md)
- [Backup & Restore](how-to/backup.md)
- [Recover from Disk Full (ENOSPC)](how-to/enospc-recovery.md)
- [Troubleshoot Refused Requests and Startup Failures](how-to/troubleshooting.md)
- [Migrate from MinIO](migrate-from-minio.md)
- [Migrate from Garage, SeaweedFS & RustFS](migrate-from-s3-stores.md)
- [Migrate from Cloud S3 (AWS S3, R2, B2, Spaces, Wasabi)](migrate-from-cloud-s3.md)

# Reference

- [Server Settings](reference/settings.md)
- [Configuration](configuration.md)
- [Operations & Deployment](operations.md)
- [Admin HTTP API](reference/admin-api.md)
- [Prometheus Metrics](reference/metrics.md)
- [S3 Error Codes](reference/error-codes.md)
- [S3 Compatibility](s3-compatibility.md)
- [Client Compatibility](client-compatibility.md)
- [Ecosystem Compatibility](ecosystem-compatibility.md)
- [Benchmarks](benchmarks.md)

# Explanation

- [Storage Layout & Crash Durability](explanation/storage-and-durability.md)
- [Group Commit & Tail Latency](explanation/group-commit-latency.md)
- [Scope & Design Non-Goals](explanation/scope-and-non-goals.md)
- [Architecture](architecture.md)
- [On-Disk Format](format.md)
- [State Machines](state-machines.md)
- [Verification Map](verification.md)
