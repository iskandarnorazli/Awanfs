# Storage Layout & Crash Durability

AwanFS is built as a single-node S3 storage engine whose on-disk format and in-memory index share one design rule: keep hot-path writes sequential, keep metadata lookups deterministic in bounded RAM, and keep crash recovery independent of total stored bytes where possible. For the byte-level specification, see [On-Disk Format](../format.md); for invariants and decision history, see [Architecture](../architecture.md).

## Why 4096-Byte WORM Needle Volumes Instead of One File per Object

Storing every S3 object as an individual file delegates object lookup to the host filesystem. At millions of small objects, each `PUT` pays directory entry allocation, inode creation, metadata journaling, and at least one `fsync` on both the file and its parent directory, while each cold `GET` traverses directory structures and suffers small-file fragmentation.

AwanFS avoids per-object filesystem metadata on the main data path by packing objects into append-only, write-once-read-many (WORM) volume slabs (`volume_NNNN.dat`), aligned to 4096-byte sectors:

- **One atomic reservation per write:** Concurrent writers reserve their byte range in the active volume using an atomic offset fetch-and-add (`fetch_add`). Writers then copy payloads into disjoint sector-aligned slots in parallel without taking a global filesystem directory lock.
- **Self-describing records:** Each needle carries a 64-byte `AWN3` header containing both a header CRC32C and a payload CRC32C, followed by the key, an optional attributes block (tags, ACLs, retention, legal hold, SSE metadata), and the payload padded to the next 4096-byte boundary.
- **No silent partial-write promotion:** For streamed `PUT` uploads larger than `4 MiB`, the writer reserves its offset up front and writes the 64-byte header sector last. If the process crashes mid-stream, the missing or torn header fails the header CRC check at recovery rather than exposing truncated bytes.
- **Growing volumes instead of sparse pre-allocation:** New volumes grow as written (extending in chunks past `64 MiB` and trimming trailing zeros on reopen) rather than initializing 32 GiB sparse files. Measuring Windows `FlushFileBuffers` showed that flushing a 32 GiB sparse volume cost `7.75 ms` per commit versus `0.59 ms` for a growing volume, a bottleneck that cut 64 KiB PUT throughput by nearly an order of magnitude on Windows ([Architecture](../architecture.md)).

```text
volume_NNNN.dat (4096-byte sector aligned)
+-------------------+-----------------------------------+-----------------------------------+
| Superblock (4096B)| Needle 0 (4096B aligned)          | Needle 1 (4096B aligned)          |
| magic: SUPB       | [AWN3 64B][Key][Attrs][Data][Pad] | [AWN3 64B][Key][Attrs][Data][Pad] |
+-------------------+-----------------------------------+-----------------------------------+
```

The exception to needle packing is staged multipart upload parts (`.staging/upload-<hex>/part_NNNNN.dat`). Writing parallel `UploadPart` streams to separate staging files prevents kernel per-file write lock serialization on Windows, and `CompleteMultipartUpload` records an `AWNMPU1` manifest needle in the volume without copying part payloads.

## Why a Binary Journal (`volume_NNNN.idx`) Pairs with `AWN3` Headers

Each volume pairs its data slab (`volume_NNNN.dat`) with a binary journal (`volume_NNNN.idx`) made of fixed 42-byte records (`key_hash`, `volume_id`, `offset`, `total_length`, `payload_length`, `flags`, and `payload_crc32c`).

At first glance, pairing an append-only volume with a second journal looks redundant because the volume already holds self-describing `AWN3` headers. The journal solves two practical problems:

1. **Stepping past torn or abandoned gaps:** Because writers reserve offsets before payloads finish arriving, an aborted or crashed streamed `PUT` can leave an unwritten or zeroed gap inside the volume. Without the journal, sequential boot scanning would have to probe sector by sector or stop at the first invalid sector and discard valid needles written after the gap.
2. **Keeping normal restarts sub-linear in payload bytes:** Reading and CRC-checking every payload byte in a multi-terabyte store at boot makes restart time scale with total stored capacity. Because AwanFS writes a `.idx` record only during sync strictly after the volume data itself is synced (`#412`), a needle recorded in the journal is known to have reached stable storage before its journal entry was written.

At startup, recovery still validates every needle's `AWN3` header CRC, key bytes, and attributes block, and verifies payload CRC32C checksums for any unjournaled tail entries beyond the journal's frontier. Full payload CRC verification across every needle remains available on demand via `--verify-payloads-at-boot` (for example after suspected disk corruption) and continuously in the background at a bounded rate via `--scrub-mib-per-sec`.

## Why the 64-Byte Columnar SoA Index and Leveled Spill Segments Exist

On the read path, a cold `GET` must locate an object's volume ID, offset, size, ETag, and flags without scanning disk directories or chasing heap pointers. AwanFS separates the hot in-memory lookup structures from disk persistence:

- **64-byte `ObjectMeta` Struct-of-Arrays (SoA):** Storing fixed 64-byte metadata rows in flat contiguous arrays keeps per-object RAM compact and cache-friendly, storing keys in a separate Key String Arena referenced by `(offset, length)` slices (`key_slice`).
- **`XXH3` hash table plus ordered `BTreeMap` and leveled `SpillIndex`:** Point lookups (`GET`, `HEAD`, conditional checks) hash `(bucket_id, key)` with `XXH3` for constant-time row lookup, while `ListObjectsV2` prefix and delimiter queries merge the per-bucket in-memory `BTreeMap` with immutable leveled `SpillIndex` segments in UTF-8 lexicographical order without scanning unrelated keys.
- **Positioned reads (`pread` / `seek_read`) over unbounded memory maps:** Objects and needle headers are read through positioned OS calls rather than keeping active volumes memory-mapped across all reads. Reading through a memory map pins resident file pages outside `--memory-budget` and, on Windows, slows `FlushFileBuffers` proportionally to mapped dirty/resident pages on the active volume ([Architecture](../architecture.md)). Positioned reads bound cold `GET`s to a single `pread()` / `seek_read()` syscall for small objects while keeping streaming buffers accounted inside `--memory-budget`.
- **Leveled sorted segments (`meta/seg_<seq>.seg`) instead of an embedded KV engine:** When keys spill past the in-memory budget, AwanFS flushes sorted 64-byte rows into immutable 4096-byte-blocked level segments with fence keys and per-block Bloom filters, rather than embedding `redb`. Because the volumes are the source of truth, transactional B-tree write amplification in `redb` added heavy per-PUT overhead without serving as the durability log; in 10M-key measurements, immutable sorted segments ingested keys over 200x faster while halving disk usage ([Architecture](../architecture.md)).

## Why Updates Append Instead of Overwriting in Place

In AwanFS, overwriting a key, deleting a key, or mutating tags, ACLs, Object Lock retention, or legal hold never modifies an existing needle in place:

- **Overwrites** append a new needle and update the live index atomically under the per-key lock.
- **Deletes** append a tombstone (or versioned delete marker) needle.
- **Mutable metadata changes** append a compact `0x200` attribute-update needle naming the target version rather than copying the object's payload bytes.

Keeping writes append-only eliminates read-modify-write locking against active readers and avoids fragmenting variable-length payloads when an updated object shrinks or grows. The trade-off is dead space from superseded needles and tombstones, which background compaction reclaims asynchronously.

Compaction first seals the target volume so new reservations route to the active volume, waits until any in-flight reservations in the sealed volume finish writing their headers (avoiding the race where a concurrent write is omitted before unlink), and then migrates only live needles and the latest live attribute updates per group. On Linux XFS and Btrfs filesystems, compaction clones live extents via `ioctl(FICLONERANGE)` without copying payload bytes; on ext4, tmpfs, and Windows NTFS, it falls back to sector-aligned copies throttled by `--compaction-rate` (`50 MB/s` default) so space reclamation does not starve foreground traffic.

## Related Documentation

- [Architecture](../architecture.md): animated data-path walkthroughs, architectural invariants, and numbered design decisions.
- [On-Disk Format](../format.md): byte layouts for `AWN3` needles, `.idx` records, `meta/seg_*.seg` files, `AWE2` (`AWE1` legacy) encryption frames, and `buckets.manifest`.
- [State Machines](../state-machines.md): pure transition tables governing volumes, keys, group commit epochs, and compaction.
- [Verification Map](../verification.md): TLA+ models, seeded crash simulation (`SimFs`), and fuzzers that verify these invariants.
- [Durability, Compaction, Scrub, and Memory Budget](../how-to/memory-and-durability.md): operator guide for tuning `--durability`, `--reclaim-within`, `--scrub-mib-per-sec`, and `--memory-budget`.
