# Run AwanFS as a System Service (Linux systemd & Windows Service)

Run `awanfs` automatically at boot and manage graceful shutdowns (`SIGTERM` on Linux, Windows SCM `Stop` / `Shutdown` on Windows) using the native service manager.

## Linux `systemd` Service

### 1. Install the binary and environment file

If you built from source or unpacked a release tarball, place `awanfs` at `/usr/local/bin/awanfs` and create `/etc/awanfs/awanfs.env` with restricted `0600` permissions:

```bash norun: requires root privileges and systemd host
sudo install -m 0755 ./server/target/release/awanfs /usr/local/bin/awanfs
sudo mkdir -p /etc/awanfs
sudo tee /etc/awanfs/awanfs.env >/dev/null <<'EOF'
AWANFS_ACCESS_KEY=s3admin
AWANFS_SECRET_KEY=replace-with-a-32-byte-random-secret
# AWANFS_LISTEN=0.0.0.0
# AWANFS_DURABILITY=group
EOF
sudo chmod 0600 /etc/awanfs/awanfs.env
```

(If you installed via `.deb` or `.rpm`, the package already installs `/usr/bin/awanfs`, the `awanfs` unit, the `awanfs` user, `/var/lib/awanfs`, and `/etc/awanfs/awanfs.toml`.)

### 2. Install the systemd unit and start the service

Create the dedicated `awanfs` system user (done automatically by `install.sh --systemd` and the `.deb`/`.rpm` packages), then write `/etc/systemd/system/awanfs.service` (kept in [`deploy/systemd/awanfs.service`](../../deploy/systemd/awanfs.service)):

```bash norun: requires root privileges and systemd host
sudo useradd --system --user-group --home-dir /var/lib/awanfs --no-create-home --shell /usr/sbin/nologin awanfs
cat <<'EOF' | sudo tee /etc/systemd/system/awanfs.service >/dev/null
# AwanFS S3 server as a systemd service (#49).
# Install: create the awanfs system user (done automatically by install.sh --systemd and .deb/.rpm),
# copy awanfs to /usr/local/bin, this file to /etc/systemd/system/, and put the keys
# in /etc/awanfs/awanfs.env (mode 0600):
#   AWANFS_ACCESS_KEY=...
#   AWANFS_SECRET_KEY=...
#   # AWANFS_LISTEN=0.0.0.0     (default 127.0.0.1)
#   # AWANFS_DURABILITY=group   (group, fast or strict)
# then: systemctl daemon-reload && systemctl enable --now awanfs

[Unit]
Description=AwanFS S3-compatible object store
After=network-online.target local-fs.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=/etc/awanfs/awanfs.env
ExecStart=/usr/local/bin/awanfs --port 9000 --data-dir /var/lib/awanfs
# SIGTERM starts the graceful shutdown: no new connections, requests in flight finish (up to
# 30 s), every volume is synced, exit 0.
KillSignal=SIGTERM
TimeoutStopSec=45
Restart=on-failure
RestartSec=2

User=awanfs
Group=awanfs
StateDirectory=awanfs
StateDirectoryMode=0700
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectKernelLogs=yes
ProtectControlGroups=yes
ProtectClock=yes
ProtectHostname=yes
RestrictNamespaces=yes
RestrictRealtime=yes
RestrictSUIDSGID=yes
LockPersonality=yes
MemoryDenyWriteExecute=yes
SystemCallArchitectures=native
SystemCallFilter=@system-service
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX
CapabilityBoundingSet=
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF
```

The unit file configures:

- `User=awanfs`, `Group=awanfs`, and `StateDirectory=awanfs` (`/var/lib/awanfs`, mode `0700`)
- `EnvironmentFile=/etc/awanfs/awanfs.env` (read by systemd as `root` before dropping privileges)
- `ExecStart=/usr/local/bin/awanfs --port 9000 --data-dir /var/lib/awanfs`
- `KillSignal=SIGTERM` and `TimeoutStopSec=45` (so in-flight requests drain for up to 30 s and volumes sync cleanly before exit)
- `LimitNOFILE=65536` and systemd filesystem/syscall sandboxing

Note on `0600` external files: ensure any secret files passed to `--config`, `--key`, `--sse-master-key-file`, or `--sse-kms-keys-file` are owned by `awanfs:awanfs` with mode `0600` (`sudo chown awanfs:awanfs /etc/awanfs/*.key /etc/awanfs/awanfs.toml && sudo chmod 600 /etc/awanfs/*.key /etc/awanfs/awanfs.toml`) so the `awanfs` service user can read and reload them while preventing group/world access.

Enable, start, stop, restart, and inspect the service:

```bash norun: requires root privileges and systemd host
sudo systemctl daemon-reload
sudo systemctl enable --now awanfs
sudo systemctl status awanfs
sudo systemctl restart awanfs
sudo systemctl stop awanfs
sudo journalctl -u awanfs -f
```

## Windows Service

On Windows, `awanfs.exe service` registers and controls a native Windows Service Control Manager (SCM) service named `awanfs`. All `service` subcommands require an **elevated Administrator** PowerShell or Command Prompt.

### 1. Prepare configuration or environment variables

Generate a BOM-less UTF-8 starter configuration file (optional if you pass `AWANFS_ACCESS_KEY` / `AWANFS_SECRET_KEY` environment variables instead):

```powershell norun: requires Administrator PowerShell to write under C:\ProgramData\awanfs
New-Item -ItemType Directory -Force -Path C:\ProgramData\awanfs\data | Out-Null
[System.IO.File]::WriteAllLines("C:\ProgramData\awanfs\awanfs.toml", (.\awanfs.exe init-config --profile production), (New-Object System.Text.UTF8Encoding $false))
```

### 2. Register, start, and manage the service

`service install` forwards every server flag (`--port`, `--listen`, `--data-dir`, `--config`, `--cert`, `--key`, `--client-ca`, `--durability`, `--sse-master-key-file`, `--allow-anonymous`, and any other `awanfs` options), resolving relative paths to absolute paths. Add `--profile production` once `--cert` and `--key` TLS files are configured (production mode refuses to start without TLS):

```powershell norun: requires elevated Administrator privileges and Windows SCM registration (verified in windows-service.yml)
.\awanfs.exe service install --port 9000 --data-dir C:\ProgramData\awanfs\data --config C:\ProgramData\awanfs\awanfs.toml
.\awanfs.exe service start
.\awanfs.exe service status
.\awanfs.exe service stop
.\awanfs.exe service uninstall
```

What `service install` sets up automatically:

- **Account and recovery:** Registers service `awanfs` under the `NT SERVICE\awanfs` virtual account with `AutoStart` at boot and `Restart` recovery on failure.
- **ACLs:** Creates `%ProgramData%\awanfs\logs` and grants `NT SERVICE\awanfs` read/write ACLs on `%ProgramData%\awanfs\logs` and `--data-dir`, plus read ACLs on `--config`, `--cert`, `--key`, `--client-ca`, `--sse-master-key-file`, and `--sse-kms-keys-file`.
- **Environment variables:** Any `AWANFS_*` or `S3_*` variables present in your shell at `service install` time (such as `AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`) are persisted for the service.
- **Logs:** Lifecycle events, listening addresses, errors, and `"clean shutdown"` are written to `%ProgramData%\awanfs\logs\awanfs-service.log` and the Windows Event Log (`Application`, source `awanfs`).
- **Uninstall:** `service uninstall` stops and removes the SCM registration while leaving `--data-dir` and logs intact.

On Linux and macOS, `awanfs service ...` prints `awanfs service is only supported on Windows` and exits `2`.

## Homebrew Service (macOS & Linux)

When installed from [`packaging/homebrew/awanfs.rb`](../../packaging/homebrew/awanfs.rb) (see [Install with Homebrew](../quickstart.md#install-with-homebrew-macos-apple-silicon--linux)), the formula ships a `service` block managed by `brew services` (`launchd` on macOS, `systemd` on Linux).

### 1. Generate the `0600` configuration file

Because `awanfs` refuses to start without credentials, generate `$(brew --prefix)/etc/awanfs/awanfs.toml` with owner-only permissions before starting the service:

```bash norun: requires Homebrew installation of awanfs and writes secret config under Homebrew prefix
mkdir -p "$(brew --prefix)/etc/awanfs"
awanfs init-config > "$(brew --prefix)/etc/awanfs/awanfs.toml"
chmod 600 "$(brew --prefix)/etc/awanfs/awanfs.toml"
awanfs check-config --config "$(brew --prefix)/etc/awanfs/awanfs.toml"
```

### 2. Start, inspect, and stop with `brew services`

The Homebrew service runs `$(brew --prefix)/opt/awanfs/bin/awanfs --port 9000 --data-dir $(brew --prefix)/var/awanfs --config $(brew --prefix)/etc/awanfs/awanfs.toml` and writes logs to `$(brew --prefix)/var/log/awanfs.log`:

```bash norun: manages background AwanFS daemon via brew services
brew services start awanfs
curl -sf http://127.0.0.1:9000/_awanfs/health/ready
brew services info awanfs
brew services restart awanfs
brew services stop awanfs
```

