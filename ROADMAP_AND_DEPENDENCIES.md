# AwanFS roadmap and dependencies

Plan of record since 2026-11-12. The GitHub milestones Phase 1-5 hold the issues, and GitHub's "blocked by" links record the order inside them. The decisions behind the plan are in [`ARCHITECTURE.md`](ARCHITECTURE.md#0-decisions-2026-11-12). The earlier plan, written while this code lived in awan-lang, is in git history.

## Phases

| Phase | Goal | Issues |
|---|---|---|
| 1. Correctness and security | Acknowledged data is kept and readable; only authorised clients get in; failures are errors | #35 auth, #38 recovery gaps, #29 durability modes, #37 volume rollover, #36 streaming bodies and size limit, #39 DELETE errors, #40 index full, #14 safe compaction; closing #12, #17, #18, #19, #22, #24 after #33, and #23 after #36 |
| 2. Production operations | What an operator needs to run it | #41 logs and request IDs, #42 `/metrics`, #43 tracing, #44 health, #45 Grafana and alerts, #46 access log, #47 s3-tests, #48 fuzzing, #49 packaging, #30 TLS, #53 IAM, #123 S3 conformance (#111-#122) |
| 3. Scale and efficiency | Grow past one disk's worth of metadata and data without losing speed | #50 format version, #26 tiered metadata segments and Bloom filter (replacing redb: decision 59, go after #207's measurement at 10M keys), #51 compression, #28 compaction throttle, #104 copy-on-write cloning, #31 versioning, #322 a partitioned store across cores and disks (decision 69) |
| 4. Multi-node (future) | High availability across machines | #52 clustering design, #27 multi-drive erasure coding, #15 erasure and heartbeat code |
| 5. Distribution and developer experience (now, before 4) | People can install AwanFS, trust what they install, and get started from the docs; the first experience is measured before and after each change | #673 first-object measurement; #649 `--version`, #650 release numbers and changelog; #651 ARM64 binaries, #652 release smoke test, #653 upgrade test, #627 pinned actions, #628 SBOM and provenance; #630 and #654 container image; #668 install script, #664 Windows service, #655 packages, #656 Compose, #657 Helm, #658 Homebrew, #671 source tarball, #675 crates.io; #666 docs examples run in CI, #667 S3 compatibility reference, #669 docs set, #540 and #623 docs site, #665 migration from MinIO, #670 client compatibility, #674 backup; #659 to #662 operator tools and Scorecard; #672 repository basics |

Since 2026-11-14 the conformance work has its own milestones, "Conformance 0: foundations" to
"Conformance 4: beyond S3 (decide first)"; their order and reasons are in
[`CONFORMANCE_DESIGN.md`](CONFORMANCE_DESIGN.md) section 10, and the tracker is #123. Who may
take which issue is in [`AGENTS.md`](AGENTS.md).

Phase 5 was added on 2026-12-04 (owner): distribution work was filed under Phase 2 and moved to its own milestone. It runs before Phase 4.

## Status (2026-12-28)

- **Phase 1:** done (including `#29` durability modes, `#35` auth, `#36` streaming, `#37` volume rollover, `#38` recovery, `#14` safe compaction, `#846`/`#848`/`#851` forensic hardening, `#882`/`#886` SigV4/protocol hardening, `#881` `AWE2` + `TAG_SSE v3` format 4, `#898` `--etag-mode write-unique`, `#899` `--features kms-external`, `#900` `--features pq-tls`/`worm-notary`, `#901` `--security-audit-sink`, and v0.6.0 governance/security gates).
- **Phase 2:** done (`688` Ceph `s3-tests` passing on every PR; `56` tracked features in `features.toml`: `42` supported, `4` partial, `0` not supported, `10` out of scope; `522 / 656` MinIO Mint, `#30` TLS + `#360` mTLS/SPIFFE IAM, `#53` IAM, `#800` clock-jump freeze, `#801` `?website` CRUD + `#904` `--website-listen`, `#802` buffered bucket access logging, `#870` `--event-sink`, `#901` `--security-audit-sink`, `#359` per-bucket durability).
- **Phase 3:** done for single-node scale (`#13`, `#26` leveled metadata segments, `#28` compaction throttle, `#31` versioning, `#50` & `#881` format version 4, `#51` compression, `#27` single-node multi-drive JBOD + hybrid Reed-Solomon erasure coding via `--pool-dirs`, `#849` `StorageEngine` slot/arena reclaim, `#879` SigV4 hot-path optimization, `#767` Linux `sendfile(2)` large GETs, `#490` multi-buffer SIMD MD5, `#903` Direct I/O E2E coverage).
- **Phase 5 (Distribution & DX):** done (`v0.1.0` through `v0.4.0` releases, `install.sh`/`install.ps1`, `#658` Homebrew formula, `crates.io`, `ghcr.io` multi-arch distroless containers, `.deb`/`.rpm`, Helm, Compose, Windows Service, docs site, client & ecosystem matrices, and cross-client parity contracts in `contracts/client-parity/`).
- **Phase 4 (Multi-Node Clustering, `#799`, `#897`):** done behind the opt-in `--features cluster` Cargo feature ([`CLUSTERING.md`](CLUSTERING.md), Decision 64); full `--cluster` CLI wiring, per-partition `AWN3` volumes + `.idx` journals, bounded CRC32C binary `.rlog` + sealed-volume catch-up, Raft control plane + replicated bucket DDL, reloadable peer mTLS + SPIFFE identity, live S3-to-cluster bridge with zero overhead on single-node default binaries, multi-node DST, and TLA+ models (`ClusterReplication.tla`, `RebalanceMove.tla`).

## Order inside and across phases

An arrow points from an issue to the issues it unblocks.

```mermaid
flowchart LR
    subgraph P1["Phase 1"]
        I35["#35 auth"]
        I38["#38 recovery gaps"] --> I29["#29 durability modes"]
        I38 --> I37["#37 volume rollover"] --> I14["#14 safe compaction"]
        I36["#36 streaming bodies"] --> I23["#23 streaming digest"]
        I39["#39 DELETE errors"]
        I40["#40 index full"]
    end
    subgraph P2["Phase 2"]
        I41["#41 logs"] --> I43["#43 tracing"]
        I41 --> I46["#46 access log"]
        I42["#42 /metrics"] --> I45["#45 Grafana"]
        I44["#44 health"] --> I49["#49 packaging"]
        I47["#47 s3-tests"]
        I53["#53 IAM"]
        I30["#30 TLS"]
        I48["#48 fuzzing"]
    end
    subgraph P3["Phase 3"]
        I207["#207 redb vs segments"] --> I26["#26 metadata segments"]
        I50["#50 format version"] --> I26
        I50 --> I51["#51 compression"]
        I50 --> I31["#31 versioning"]
        I28["#28 CoW compaction"]
        I26 --> I322["#322 partitioned store"]
        I326["#326 client not the cap"] --> I262["#262 PUT core cap"] --> I322
        I316["#316 index P99"] --> I322
    end
    subgraph P4["Phase 4"]
        I52["#52 clustering design"] --> I27["#27 multi-drive EC"]
        I52 --> I15["#15 erasure code"]
    end
    I322 --> I52
    I35 --> I46
    I35 --> I47
    I35 --> I53
    I37 --> I50
    I36 --> I51
    I14 --> I28
```

## Gates

Every issue's gate is a test or a CI check. Two rules hold for all of them:
- No wall-clock thresholds. Performance is gated by exact work counts per request type (`server/tests/work_count_test.rs`) and by the nightly AwanFS/MinIO ratio (`benchmarks/ratio_check.py`).
- A test that fails before the change it guards, recorded in the commit message.
