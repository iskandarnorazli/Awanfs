# Upgrade and Roll Back AwanFS

Safely upgrade standalone binaries, `.deb`/`.rpm` packages, Docker deployments, or source builds while preserving stored volumes and format compatibility.

## 1. Pre-Upgrade Checklist

Before replacing the `awanfs` binary or container image:

1. **Check the running version and stored format:**

   ```bash norun: inspects installed awanfs version and format number
   awanfs --version
   ```

   Output follows `awanfs <version> (<commit>, format <n>, <target>)` (also exported on `/_awanfs/metrics` as `awanfs_build_info`). Note the `format <n>` value in case you ever need to roll back.

2. **Take a snapshot backup** of `--data-dir` plus external config, TLS, and SSE key files (see [Backup and Restore](backup.md)).
3. **Stop the server cleanly** if upgrading manually (`Ctrl-C`, `SIGTERM`, `sudo systemctl stop awanfs`, or `awanfs.exe service stop`) so all in-flight requests drain and every volume flushes to disk.

## 2. Upgrade Standalone Binaries with `awanfs update`

Binaries installed via `install.sh`, `install.ps1`, or release archives can check for and install updates over HTTPS (`#714`):

```bash norun: requires published GitHub release and replaces running binary
awanfs update --check
awanfs update
awanfs update --version v0.4.0
```

What `awanfs update` verifies before touching the executable:

1. **Package and container guards:** Unless `--force` is passed, `awanfs update` refuses to overwrite binaries owned by `.deb` (`dpkg -S`), `.rpm` (`rpm -qf`), `/usr/bin/awanfs`, or running inside a container (`/.dockerenv`, `/run/.containerenv`, `container`, or container cgroups), printing the matching `apt`, `dnf`, or `docker pull` command instead.
2. **HTTPS and SHA-256 verification:** Downloads the release binary for the compiled target (`x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, or `aarch64-apple-darwin`) and its `.sha256` file over HTTPS using system root CAs (`rustls-native-certs`). Refuses HTTP URLs and HTTP redirects, and aborts with the original binary untouched on any checksum mismatch.
3. **Optional Ed25519 signature check:** When `AWANFS_UPDATE_PUBKEY` is set (64 hex chars, base64, or a file path), `awanfs update` also downloads `<asset>.sig` and verifies the Ed25519 signature before installing.
4. **Smoke test and atomic swap:** Runs `<new-bin> --version` on the downloaded staging file before swapping. On Unix it sets mode `0755` and atomically renames over the executable; on Windows it moves the current executable to `<exe>.old`, moves the verified binary into place, and cleans `.old` best-effort.
5. **Manual service restart:** `awanfs update` never restarts a running daemon automatically. Restart the service yourself once the binary swap finishes (`sudo systemctl restart awanfs` on Linux, or `awanfs.exe service stop` followed by `awanfs.exe service start` on Windows).

Environment overrides for private mirrors or air-gapped networks: `AWANFS_UPDATE_BASE_URL`, `AWANFS_UPDATE_CA_FILE` (PEM root CA bundle), and `AWANFS_UPDATE_PUBKEY`.

## 3. Upgrade Package, Container, or Source Deployments

### Debian / Ubuntu (`.deb`)

```bash norun: requires downloaded release package and root privileges
sudo systemctl stop awanfs
sudo apt install ./awanfs_<version>_amd64.deb   # or ..._arm64.deb
sudo systemctl start awanfs
```

### Fedora / RHEL (`.rpm`)

```bash norun: requires downloaded release package and root privileges
sudo systemctl stop awanfs
sudo dnf install ./awanfs-<version>.x86_64.rpm   # or ...aarch64.rpm
sudo systemctl start awanfs
```

### Docker and Docker Compose

Pin or update the image tag in your Compose `.env` or command, pull the new image, and recreate the container (Docker sends `SIGTERM` for a clean stop before starting the new container):

```bash norun: requires container daemon and Docker Compose
docker compose -f deploy/compose/docker-compose.yml pull awanfs
docker compose -f deploy/compose/docker-compose.yml up -d awanfs
```

For standalone `docker` containers (without Compose), pull the target tag, stop and remove the old container, and start a new one against the same persistent volume and credentials:

```bash norun: requires container daemon and published GHCR image tag
docker pull ghcr.io/iskandarnorazli/awanfs:<tag>
docker stop awanfs
docker rm awanfs
docker run -d --name awanfs --restart unless-stopped \
  -p 9000:9000 \
  -v awanfs-data:/data \
  -e AWANFS_ACCESS_KEY=s3admin \
  -e AWANFS_SECRET_KEY=s3secret \
  ghcr.io/iskandarnorazli/awanfs:<tag>
```

### Source builds

Rebuild the release binary, stop the running service cleanly, replace the installed executable, and start the service again.

Linux (systemd):

```bash norun: requires source checkout, Rust toolchain, root privileges, and systemd host
cargo build --locked --release --manifest-path server/Cargo.toml
sudo systemctl stop awanfs
sudo install -m 0755 ./server/target/release/awanfs /usr/local/bin/awanfs
sudo systemctl start awanfs
```

Windows (Administrator PowerShell):

```powershell norun: requires source checkout, Rust toolchain, and elevated Administrator PowerShell
cargo build --locked --release --manifest-path server/Cargo.toml
& "C:\Program Files\awanfs\awanfs.exe" service stop
Copy-Item .\server\target\release\awanfs.exe "C:\Program Files\awanfs\awanfs.exe" -Force
& "C:\Program Files\awanfs\awanfs.exe" service start
```

## 4. Upgrading to `v0.4.0` (Format 3 to Format 4)

`v0.4.0` raises `FORMAT_VERSION` from `3` to `4` to write `AWE2` chunk framing and `TAG_SSE v3` object-bound encryption metadata (`#881`).

- **In-place read compatibility:** Existing `format-1`, `format-2`, and `format-3` volumes (including legacy `AWE1` and `TAG_SSE v1–v2` encrypted objects) open and serve transparently with no offline conversion.
- **New writes use Format 4:** Newly created volumes and newly written encrypted objects use Format 4 (`AWE2` + `TAG_SSE v3`).
- **Take a pre-upgrade snapshot before upgrading:** Once `v0.4.0` creates a Format-4 volume or writes Format-4 metadata, `v0.3.x` binaries will refuse to open the directory (`format 4 > 3`). Rolling back to `v0.3.x` after writing Format-4 data requires restoring your pre-upgrade filesystem snapshot.

## 5. Upgrading from a Pre-#412 Build

If you are upgrading from a build older than `#412`: either stop the old server cleanly (`Ctrl-C` or `SIGTERM`) before upgrading, or start the new binary **once** with `--verify-payloads-at-boot`. Pre-`#412` builds wrote journal records before syncing payloads, so after an unclean crash a journal entry could point to a needle whose payload never reached disk whole.

## 6. Downgrade and Rollback Caveats

- Never downgrade directly across a stored format bump (`format <n>` printed by `awanfs --version`): an older binary cannot read volumes or manifests written in a newer format.
- To roll back within the same `FORMAT_VERSION`, stop the service cleanly, downgrade the binary or package, inspect the volumes read-only while stopped, and start the service:

```bash norun: example binary and package rollback commands (requires target version and privileges)
# Standalone binary rollback:
sudo systemctl stop awanfs
awanfs update --version vX.Y.Z --force
sudo -u awanfs awanfs inspect-volume /var/lib/awanfs
sudo systemctl start awanfs

# Debian / Ubuntu (.deb) rollback:
sudo systemctl stop awanfs
sudo apt install --allow-downgrades ./awanfs_<prev-version>_amd64.deb
sudo systemctl start awanfs

# Fedora / RHEL (.rpm) rollback:
sudo systemctl stop awanfs
sudo dnf downgrade ./awanfs-<prev-version>.x86_64.rpm
sudo systemctl start awanfs
```

- To roll back after an upgrade that bumped `FORMAT_VERSION` or changed persisted state: stop the server (`sudo systemctl stop awanfs` or `.\awanfs.exe service stop`), restore your pre-upgrade filesystem snapshot and external config/key archive following [Backup and Restore](backup.md), verify the restored directory offline with `awanfs inspect-volume <data-dir>`, reinstall the previous binary version, and start the service.
- Verify health after any upgrade or rollback with `awanfs status --url http://127.0.0.1:9000` (or your `--admin-listen` address) and `GET /_awanfs/health/ready`.
