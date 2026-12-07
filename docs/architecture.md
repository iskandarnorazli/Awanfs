## Visual Walkthrough: How AwanFS Works

Animated walkthroughs of AwanFS's core data and control paths, built directly from the invariants and on-disk layouts in the specification below.

<div class="awan-arch-grid">
  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>1. 4096B WORM Needle Append &amp; Group Commit</h3>
      <p>Concurrent PUTs reserve 4096-byte aligned offsets atomically with <code>fetch_add</code>, append self-describing <code>AWN3</code> needles and 42-byte <code>.idx</code> records, then flush once via group commit <code>fdatasync</code> before publishing to the live index.</p>
    </div>
    <div class="awan-arch-frame">
      <img src="assets/arch-write-path.gif" alt="Animation of 4096B WORM needle append, atomic offset reservation, and group commit fdatasync" width="854" height="480">
    </div>
    <div class="awan-arch-card-links">
      <a href="#3-on-disk-storage-layout-worm-needle-volumes--crash-recovery">On-Disk Needle Layout &rarr;</a>
      <a href="#4-end-to-end-object-lifecycle--concurrency-flow">Lifecycle Flow &rarr;</a>
    </div>
  </article>

  <article class="awan-arch-card">
    <div class="awan-arch-card-head">
      <h3>2. 64B Columnar SoA Index &amp; Single-Read Cold GET</h3>
      <p>Keys resolve through the <code>XXH3</code> hash table and Adaptive Radix Tree (ART) prefix index to a 64-byte <code>ObjectMeta</code> Struct-of-Arrays row, then fetch bytes in a single positioned <code>pread()</code> with zero filesystem inode walks.</p>
    </div>
    <div class="awan-arch-frame">
      <img src="assets/arch-columnar-index.gif" alt="Animation of 64B columnar SoA ObjectMeta lookup and single positioned pread cold GET" width="854" height="480">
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
      <img src="assets/arch-multipart-extents.gif" alt="Animation of zero-copy multipart upload and O(log P) range extent streaming" width="854" height="480">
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
      <img src="assets/arch-recovery-compaction.gif" alt="Animation of crash recovery journal replay, torn-tail drop, and rate-limited live compaction" width="854" height="480">
    </div>
    <div class="awan-arch-card-links">
      <a href="#3-on-disk-storage-layout-worm-needle-volumes--crash-recovery">Recovery &amp; Compaction &rarr;</a>
      <a href="#b-32-gib-sparse-pre-allocation-durability-modes--crash-recovery">Durability Modes &rarr;</a>
    </div>
  </article>
</div>

{{#include ../ARCHITECTURE.md}}
