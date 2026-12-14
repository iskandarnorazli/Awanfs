# Recover from Disk Full (`ENOSPC`)

Diagnose disk exhaustion (`ENOSPC`) on an AwanFS storage volume, free emergency headroom safely, delete unneeded objects, and verify space reclamation via background compaction (`--reclaim-within`) without losing committed data.

## 1. How AwanFS Behaves on `ENOSPC`

- **Writes fail closed:** When the filesystem backing `--data-dir` (or a drive in `--pool-dirs`) runs out of space, `PutObject`, `UploadPart`, and `CompleteMultipartUpload` return `500 InternalError` rather than acknowledging partial or torn needles.
- **Committed reads remain intact:** Previously acknowledged objects remain readable (`GetObject`, `HeadObject`, `ListObjectsV2`) with full CRC32C verification while the disk is full.
- **Deletes append tombstones:** `DeleteObject` appends a small sector-aligned tombstone needle to the volume log. Physical disk blocks are returned to the OS when background compaction rewrites the volume (copying live needles into a new volume file and unlinking the old volume file).

## 2. Diagnose `ENOSPC`

1. Check filesystem free space and inode availability on the host:

   ```bash norun: inspects host filesystem space for the AwanFS data directory
   df -h /var/lib/awanfs
   df -i /var/lib/awanfs
   ```

2. Inspect AwanFS volume and reclamation metrics on `/_awanfs/metrics`:

   ```bash norun: queries live Prometheus metrics endpoint on running server
   curl -sf http://127.0.0.1:9000/_awanfs/metrics | grep -E 'awanfs_(ready|volume_used_bytes|volume_free_span_bytes|bytes_pending_reclaim|oldest_pending_reclaim_seconds|requests_total)'
   ```

   Key signals:
   - `awanfs_requests_total{operation="PutObject",status="5xx"}` is rising while `df -h` shows `100%` (or near-zero available space).
   - `awanfs_bytes_pending_reclaim` shows dead bytes from deleted or overwritten objects waiting for compaction.
   - `awanfs_volume_used_bytes` reports total bytes written across open volumes (including dead needles).

## 3. Recover Safely

### Step A: Ensure Scratch Headroom Before Deleting

Because `DeleteObject` appends small tombstones and compaction writes a compacted volume before unlinking the old one, do not run recovery on a filesystem with literally `0` free bytes:

1. Remove or rotate non-AwanFS files on the same mount (stale logs, temp files, or old exports), **or** expand the underlying block device/PVC/filesystem online (for example `resize2fs` or `xfs_growfs`).
2. Never delete `.vol`, `.journal`, or `buckets.manifest` files inside `--data-dir` by hand.

### Step B: Delete Unneeded Objects

Delete obsolete objects or expire them via bucket lifecycle rules so they become eligible for compaction:

```bash norun: example object deletion against a running AwanFS server
aws --endpoint-url http://127.0.0.1:9000 s3 rm s3://my-bucket/scratch/ --recursive
```

### Step C: Allow Compaction (`--reclaim-within`) to Reclaim Space

- By default (`--auto-compaction on`), AwanFS checks volumes every 10 minutes and compacts any volume with at least 20% dead bytes (minimum 1 GiB unless `--reclaim-within` is set).
- If you need faster reclamation after deleting objects (or when dead bytes are below 20%), restart AwanFS with `--reclaim-within` set to a short window (for example `--reclaim-within 60s`) and optionally raise `--compaction-rate` (default `50` MB/s, `0` = unlimited):

  ```bash norun: restarts foreground server with short reclaim window for emergency space recovery
  awanfs --data-dir /var/lib/awanfs --reclaim-within 60s --compaction-rate 0
  ```

  See [Durability, Compaction, Scrub, and Memory Budget](memory-and-durability.md) for how `--reclaim-within` schedules passes and how reflink cloning works on XFS and Btrfs.

## 4. Verify Recovery

1. Wait until `awanfs_bytes_pending_reclaim` drops to `0` and `df -h` confirms free space has returned:

   ```bash norun: verifies pending reclaim bytes dropped to zero on running server
   curl -sf http://127.0.0.1:9000/_awanfs/metrics | grep -E 'awanfs_(bytes_pending_reclaim|oldest_pending_reclaim_seconds|volume_used_bytes)'
   df -h /var/lib/awanfs
   ```

2. Run a round-trip write and read check (`PUT` + `GET`) to confirm new writes succeed cleanly, and check `awanfs status`:

   ```bash norun: checks server readiness after ENOSPC recovery
   awanfs status --url http://127.0.0.1:9000
   ```

3. If the server stopped uncleanly during `ENOSPC`, optionally start once with `--verify-payloads-at-boot` (`AWANFS_VERIFY_PAYLOADS_AT_BOOT=1`) or run `awanfs inspect-volume /var/lib/awanfs` while stopped to confirm volume health.

## 5. Automated Verification

The continuous soak harness (`tests/soak/run_soak.py`) verifies this exact recovery loop against a real `32 MiB` Linux `tmpfs` mount in `.github/workflows/soak-24h.yml`: it fills the mount until `ENOSPC`, verifies existing committed objects remain readable with exact SHA-256 digests, frees emergency headroom, deletes filler objects, waits for `--reclaim-within 5s` compaction to reclaim volume blocks, and verifies a new `4 MiB` `PUT` succeeds.
