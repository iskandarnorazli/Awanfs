## Visual Walkthrough: How AwanFS Works

Animated walkthroughs of AwanFS's core data and control paths, built directly from the invariants and on-disk layouts in the specification below.

<div class="awan-arch-grid">
  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>1. 4096B WORM Needle Append &amp; Group Commit</h3>
      <p>Concurrent PUTs reserve 4096-byte aligned offsets atomically with <code>fetch_add</code>, append self-describing <code>AWN3</code> needles and 42-byte <code>.idx</code> records, then flush once via group commit <code>fdatasync</code> before publishing to the live index.</p>
    </div>
    <div class="awan-arch-frame">
      <video autoplay loop muted playsinline width="1920" height="1080" aria-label="Animation of 4096B WORM needle append, atomic offset reservation, and group commit fdatasync"><source src="assets/arch-write-path.mp4" type="video/mp4"></video>
    </div>
    <div class="awan-arch-card-links">
      <a href="#3-on-disk-storage-layout-worm-needle-volumes--crash-recovery">On-Disk Needle Layout &rarr;</a>
      <a href="#4-end-to-end-object-lifecycle--concurrency-flow">Lifecycle Flow &rarr;</a>
    </div>
  </article>

  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>2. 64B Columnar SoA Index &amp; Single-Read Cold GET</h3>
      <p>Keys resolve through the <code>XXH3</code> hash table and ordered per-bucket <code>BTreeMap</code> / leveled <code>SpillIndex</code> prefix index to a 64-byte <code>ObjectMeta</code> Struct-of-Arrays row, then fetch bytes in a single positioned <code>pread()</code> with zero filesystem inode walks.</p>
    </div>
    <div class="awan-arch-frame">
      <video autoplay loop muted playsinline width="1920" height="1080" aria-label="Animation of 64B columnar SoA ObjectMeta lookup and single positioned pread cold GET"><source src="assets/arch-columnar-index.mp4" type="video/mp4"></video>
    </div>
    <div class="awan-arch-card-links">
      <a href="#2-memory-model--data-structures">Memory Model &amp; SoA Table &rarr;</a>
      <a href="#a-the-flat-objectmeta-columnar-index-64-bytes--object">64B ObjectMeta Fields &rarr;</a>
    </div>
  </article>

  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>3. Zero-Copy Multipart Upload &amp; Extent Streaming</h3>
      <p>Parallel <code>UploadPart</code> requests write independent part files without lock contention; <code>CompleteMultipartUpload</code> records a compact <code>PartExtent</code> manifest with zero payload copy, and <code>Range GET</code> binary-searches <code>cumulative_end</code> to stream across extents.</p>
    </div>
    <div class="awan-arch-frame">
      <video autoplay loop muted playsinline width="1920" height="1080" aria-label="Animation of zero-copy multipart upload and O(log P) range extent streaming"><source src="assets/arch-multipart-extents.mp4" type="video/mp4"></video>
    </div>
    <div class="awan-arch-card-links">
      <a href="#c-zero-copy-multipart--clone-extent-table-flat-partextent">PartExtent Table &rarr;</a>
      <a href="#1-architectural-invariants">Architectural Invariants &rarr;</a>
    </div>
  </article>

  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>4. Crash Recovery Replay &amp; Live Compaction</h3>
      <p>On boot, recovery replays the <code>.idx</code> journal, verifies <code>CRC32C</code> checksums, drops any torn tail at the last valid 4096-byte boundary, and rebuilds the SoA index; rate-limited live compaction copies only live needles into a new volume and reclaims tombstones.</p>
    </div>
    <div class="awan-arch-frame">
      <video autoplay loop muted playsinline width="1920" height="1080" aria-label="Animation of crash recovery journal replay, torn-tail drop, and rate-limited live compaction"><source src="assets/arch-recovery-compaction.mp4" type="video/mp4"></video>
    </div>
    <div class="awan-arch-card-links">
      <a href="#3-on-disk-storage-layout-worm-needle-volumes--crash-recovery">Recovery &amp; Compaction &rarr;</a>
      <a href="#b-32-gib-sparse-pre-allocation-durability-modes--crash-recovery">Durability Modes &rarr;</a>
    </div>
  </article>

  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>5. Why AwanFS Differs from Other S3 Vendors</h3>
      <p>File-per-object stores pay directory walks, sidecar metadata, and multiple <code>fsync()</code> calls per PUT; multi-daemon/KV stores add an extra lookup and RPC/IPC hop. AwanFS reserves offsets with atomic <code>fetch_add</code>, batches group-commit <code>fdatasync()</code> (<code>3.15x</code> vs MinIO on synced 64 KiB PUT in run <code>43400978818</code>; <code>262.3 MiB/s</code> at <code>c=64</code> 4c in run <code>47664674400</code>), and serves cold GETs in one <code>pread()</code>.</p>
    </div>
    <div class="awan-arch-frame">
      <video autoplay loop muted playsinline width="1920" height="1080" aria-label="Animation comparing file-per-object, multi-daemon KV, and AwanFS WORM needle architectures for 64 KiB PUT and cold GET"><source src="assets/arch-vs-vendors.mp4" type="video/mp4"></video>
    </div>
    <div class="awan-arch-card-links">
      <a href="#1-architectural-invariants">Architectural Invariants &rarr;</a>
      <a href="#3-on-disk-storage-layout-worm-needle-volumes--crash-recovery">WORM Needle Volumes &rarr;</a>
    </div>
  </article>

  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>6. Single-Binary &amp; Container Footprint</h3>
      <p>AwanFS ships as one static Rust binary (<code>12.4 MiB</code> Linux, <code>10.4 MiB</code> Windows) and a <code>13.4 MiB</code> distroless container image with zero GC runtime, zero embedded RocksDB/C++ database or web console bloat, and a 64-byte columnar <code>ObjectMeta</code> index.</p>
    </div>
    <div class="awan-arch-frame">
      <video autoplay loop muted playsinline width="1920" height="1080" aria-label="Animation comparing compiled binary and distroless container sizes across AwanFS, SeaweedFS, Garage, and RustFS"><source src="assets/arch-footprint-comparison.mp4" type="video/mp4"></video>
    </div>
    <div class="awan-arch-card-links">
      <a href="#2-memory-model--data-structures">64B Columnar SoA &rarr;</a>
      <a href="#1-architectural-invariants">Single-Binary Invariants &rarr;</a>
    </div>
  </article>
</div>

### Compiled Binary &amp; Container Footprint (Measured)

Measured in [measurements/2026-12-06-dx-first-object-quickstart.md](../measurements/2026-12-06-dx-first-object-quickstart.md) (DX run `47694190287`):

| Store | Linux Release Binary | Windows Release Binary | Linux Container Image | Notes |
|---|---|---|---|---|
| **AwanFS** | **12.4 MiB** (13,047,608 B) | **10.4 MiB** (10,889,216 B) | **13.4 MiB** (14,068,643 B) | Single static Rust binary; `gcr.io/distroless/cc-debian12` image |
| SeaweedFS (`4.54`) | 46.4 MiB (48,705,323 B) | 47.4 MiB (49,661,289 B) | 269.6 MiB (282,730,192 B) | `weed` multi-component Go binary + container |
| Garage (`v2.5.0`) | 66.2 MiB (69,426,824 B) | not published | 26.4 MiB (27,669,457 B) | Upstream publishes Linux static binaries only; embeds LMDB/SQLite |
| RustFS (`1.0.5`) | 116.8 MiB (122,476,523 B) | 111.8 MiB (117,223,006 B) | 128.6 MiB (134,848,685 B) | Includes embedded web console and multi-drive erasure runtime |

{{#include ../ARCHITECTURE.md}}
