# Back up and restore a running server

An AwanFS data directory is restored by taking a **filesystem snapshot** of the whole
directory while the server runs. A snapshot captures every file at one instant, like a power
cut does. AwanFS recovers from a power cut: every PUT acknowledged before that instant comes
back, and nothing is left half-written (owner decision on #674).

CI tests this on btrfs. The "Backup by filesystem snapshot" workflow
(`.github/workflows/backup.yml`, script `scripts/backup_snapshot_check.py`) does the following
three times per pull request that touches the server:
- it writes objects from four clients, new keys and overwrites;
- it takes a btrfs snapshot in the middle of the writes;
- it restores the snapshot, starts a server on it and reads every key back.

The check passes only when every object acknowledged before the snapshot has its bytes, and
every other object is either absent or whole. A separate negative-control run removes the largest
volume file from a restored snapshot and confirms that the check fails with missing acknowledged
keys.

**Do not rely on `cp`, `rsync` or `tar` of the directory while the server runs.** Such a copy
reads files at different moments, so nothing guarantees that the volumes, the journal and the
manifests in it agree. (In CI, 40 runs of `cp -r` under writes, 20 of them with deletes and
compaction, happened to restore consistently; that is not a guarantee.) Stop the server first
(`systemctl stop awanfs`; it syncs every volume and exits 0), or take a snapshot.

What a backup holds: the objects, versions, bucket settings and the meta index. It does not
hold the files outside the data directory: the config file (`--config`), the TLS certificate
and key (`--cert`/`--key`, `--client-ca`), and the SSE master and KMS key files
(`--sse-master-key-file`/`--sse-kms-keys-file`). Back those up separately, and keep the SSE
key files: objects encrypted with SSE-S3 or SSE-KMS cannot be read without them.

## Back Up External Config, TLS, and SSE Key Files

Back up `/etc/awanfs` (Linux) or `C:\ProgramData\awanfs` config and key files into an encrypted off-host archive whenever you rotate keys, renew certificates, or edit `awanfs.toml`:

Linux (preserves `0600` permissions inside the archive):

```bash norun: requires root privileges to read 0600 key and config files under /etc/awanfs
STAMP=$(date +%Y%m%d-%H%M)
sudo mkdir -p /backups
sudo tar -C /etc -cpf "/backups/awanfs-etc-${STAMP}.tar" awanfs
sudo chmod 600 "/backups/awanfs-etc-${STAMP}.tar"
```

Note: `deploy/systemd/awanfs.service` runs as the dedicated `awanfs:awanfs` system user (see [Run as a System Service](services.md)); restore `/var/lib/awanfs` and external `0600` config/key files with `chown -R awanfs:awanfs` so the service can read them on startup.

Windows (elevated PowerShell; copies config, TLS, and SSE files alongside your data backup):

```powershell norun: requires Administrator PowerShell to read restricted ACLs under C:\ProgramData\awanfs
$dest = "E:\backups\awanfs-config"
New-Item -ItemType Directory -Force -Path $dest | Out-Null
foreach ($name in @("awanfs.toml", "cert.pem", "key.pem", "ca.pem", "master.key", "kms-keys.toml")) {
    $src = Join-Path "C:\ProgramData\awanfs" $name
    if (Test-Path $src) { Copy-Item -Path $src -Destination (Join-Path $dest $name) -Force }
}
```

## btrfs (tested in CI)

The data directory must be a subvolume: `btrfs subvolume create /srv/awanfs/data`.

```sh norun: requires btrfs/LVM/ZFS/VSS snapshot environment (tested in backup.yml)
# Back up, while the server runs:
STAMP=$(date +%Y%m%d-%H%M)
sudo btrfs subvolume snapshot -r /srv/awanfs/data "/srv/awanfs/backup-${STAMP}"
# Ship it elsewhere (optional):
sudo btrfs send "/srv/awanfs/backup-${STAMP}" | ssh backup-host 'btrfs receive /backups'

# Restore sequence:
# 1) Stop the server
sudo systemctl stop awanfs
# 2) Restore data directory and external config/TLS/SSE key files with owner-only permissions
sudo mv /srv/awanfs/data /srv/awanfs/data.old
sudo btrfs subvolume snapshot "/srv/awanfs/backup-${STAMP}" /srv/awanfs/data
sudo chown -R awanfs:awanfs /srv/awanfs/data
sudo tar -C /etc -xpf "/backups/awanfs-etc-${STAMP}.tar"
sudo chmod 600 /etc/awanfs/awanfs.toml /etc/awanfs/awanfs.env /etc/awanfs/*.key /etc/awanfs/*.pem /etc/awanfs/kms-keys.toml 2>/dev/null || true
# 3) Inspect the restored volumes while stopped
sudo -u awanfs awanfs inspect-volume /srv/awanfs/data
# 4) Start the server
sudo systemctl start awanfs
```

## LVM (not tested in CI)

The data directory is on its own logical volume, here `vg0/awanfs`, with free space in the
volume group for the snapshot's changes.

```sh norun: requires btrfs/LVM/ZFS/VSS snapshot environment (tested in backup.yml)
STAMP=$(date +%Y%m%d-%H%M)
sudo lvcreate --snapshot --size 10G --name awanfs-backup vg0/awanfs
sudo mkdir -p /mnt/awanfs-backup && sudo mount -o ro /dev/vg0/awanfs-backup /mnt/awanfs-backup
sudo tar -C /mnt/awanfs-backup -cf "/backups/awanfs-${STAMP}.tar" .
sudo umount /mnt/awanfs-backup && sudo lvremove -y vg0/awanfs-backup

# Restore sequence:
# 1) Stop the server
sudo systemctl stop awanfs
# 2) Restore data directory and external config/TLS/SSE key files with owner-only permissions
sudo mv /srv/awanfs/data /srv/awanfs/data.old && sudo mkdir -p /srv/awanfs/data
sudo tar -C /srv/awanfs/data -xf "/backups/awanfs-${STAMP}.tar"
sudo chown -R awanfs:awanfs /srv/awanfs/data
sudo tar -C /etc -xpf "/backups/awanfs-etc-${STAMP}.tar"
sudo chmod 600 /etc/awanfs/awanfs.toml /etc/awanfs/awanfs.env /etc/awanfs/*.key /etc/awanfs/*.pem /etc/awanfs/kms-keys.toml 2>/dev/null || true
# 3) Inspect the restored volumes while stopped
sudo -u awanfs awanfs inspect-volume /srv/awanfs/data
# 4) Start the server
sudo systemctl start awanfs
```

On XFS, mount the read-only snapshot with `-o ro,nouuid`.

## ZFS (not tested in CI)

The data directory is its own dataset, here `tank/awanfs`.

```sh norun: requires btrfs/LVM/ZFS/VSS snapshot environment (tested in backup.yml)
STAMP=$(date +%Y%m%d-%H%M)
sudo zfs snapshot "tank/awanfs@backup-${STAMP}"
sudo zfs send "tank/awanfs@backup-${STAMP}" | ssh backup-host 'zfs receive pool/awanfs'

# Restore sequence:
# 1) Stop the server
sudo systemctl stop awanfs
# 2) Roll back the dataset and restore external config/TLS/SSE key files with owner-only permissions
sudo zfs rollback -r "tank/awanfs@backup-${STAMP}"
sudo chown -R awanfs:awanfs /srv/awanfs/data
sudo tar -C /etc -xpf "/backups/awanfs-etc-${STAMP}.tar"
sudo chmod 600 /etc/awanfs/awanfs.toml /etc/awanfs/awanfs.env /etc/awanfs/*.key /etc/awanfs/*.pem /etc/awanfs/kms-keys.toml 2>/dev/null || true
# 3) Inspect the restored volumes while stopped
sudo -u awanfs awanfs inspect-volume /srv/awanfs/data
# 4) Start the server
sudo systemctl start awanfs
```

## Cloud disks (not tested in CI)

A snapshot of the one disk that holds the data directory (an EBS snapshot, a Persistent Disk
snapshot, an Azure managed-disk snapshot) is taken at one instant and works the same way. If
the data directory spans several disks, use the provider's multi-disk, crash-consistent
snapshot.

## Windows: Volume Shadow Copy (not tested in CI)

From an elevated PowerShell on Windows Server, with the data directory at `C:\ProgramData\awanfs\data` matching [Windows Service](services.md) (`Get-CimInstance` and `Invoke-CimMethod` work in both Windows PowerShell 5.1 and PowerShell 7+):

```powershell norun: requires btrfs/LVM/ZFS/VSS snapshot environment (tested in backup.yml)
$s = Invoke-CimMethod -ClassName Win32_ShadowCopy -MethodName Create -Arguments @{ Volume = "C:\"; Context = "ClientAccessible" }
$copy = Get-CimInstance Win32_ShadowCopy | Where-Object { $_.ID -eq $s.ShadowID }
cmd /c mklink /d C:\awanfs-shadow "$($copy.DeviceObject)\"
robocopy C:\awanfs-shadow\ProgramData\awanfs\data E:\backups\awanfs-data /MIR
cmd /c rmdir C:\awanfs-shadow
Remove-CimInstance -InputObject $copy
```

To restore on Windows (when running as a [Windows Service](services.md)): 1) stop the service, 2) restore `C:\ProgramData\awanfs\data` and external config/TLS/SSE key files with `NT SERVICE\awanfs` permissions, 3) run `awanfs.exe inspect-volume` while stopped, and 4) start the service:

```powershell norun: requires Administrator PowerShell and Windows SCM service registration
# 1) Stop the service
.\awanfs.exe service stop
# 2) Restore data directory and external config/TLS/SSE key files with service ACLs
robocopy E:\backups\awanfs-data C:\ProgramData\awanfs\data /MIR
icacls C:\ProgramData\awanfs\data /grant "NT SERVICE\awanfs:(OI)(CI)M" /T
foreach ($name in @("awanfs.toml", "cert.pem", "key.pem", "ca.pem", "master.key", "kms-keys.toml")) {
    $src = Join-Path "E:\backups\awanfs-config" $name
    $dst = Join-Path "C:\ProgramData\awanfs" $name
    if (Test-Path $src) {
        Copy-Item -Path $src -Destination $dst -Force
        icacls $dst /inheritance:r /grant:r "$($env:USERNAME):(R)" "NT SERVICE\awanfs:(R)"
    }
}
# 3) Inspect the restored volumes while stopped
.\awanfs.exe inspect-volume C:\ProgramData\awanfs\data
# 4) Start the service
.\awanfs.exe service start
```

## Without a snapshot-capable filesystem

Stop the server, copy the directory, and start it again. To copy objects without stopping, use
the S3 API with `rclone sync` or `aws s3 sync` to another S3 store. That copies objects, but not
the server's state (versions' history beyond the latest, bucket settings, keys). An
`awanfs backup` command that works on any filesystem is a possible follow-up if users ask
(option B on #674).

## Verify a Restored Server

Before starting on a restored host, confirm your external `--config`, `--cert`/`--key`, `--client-ca`, `--sse-master-key-file`, and `--sse-kms-keys-file` files are restored with owner-only permissions (`chmod 600` on Unix; restricted `icacls` read ACLs on Windows), and run `awanfs inspect-volume <data-dir>` while the server is still stopped.

Once started, confirm the server reaches ready state (over HTTP, or HTTPS with `--cacert` when TLS is enabled) and verify an S3 listing and object read-back to confirm restored volumes and SSE keys work end to end:

```sh norun: requires a running restored server
awanfs status --url http://127.0.0.1:9000
curl -sf http://127.0.0.1:9000/_awanfs/health/ready
# Or when TLS is enabled:
# curl -sf --cacert /etc/awanfs/cert.pem https://127.0.0.1:9000/_awanfs/health/ready

aws --endpoint-url http://127.0.0.1:9000 s3 ls
aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://<bucket>/<key> restored-check.out
```
