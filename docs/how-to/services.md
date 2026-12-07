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

Copy [`deploy/systemd/awanfs.service`](../../deploy/systemd/awanfs.service) to `/etc/systemd/system/awanfs.service`. The repository unit file configures:

- `DynamicUser=yes` and `StateDirectory=awanfs` (`/var/lib/awanfs`, mode `0700`)
- `EnvironmentFile=/etc/awanfs/awanfs.env`
- `ExecStart=/usr/local/bin/awanfs --port 9000 --data-dir /var/lib/awanfs`
- `KillSignal=SIGTERM` and `TimeoutStopSec=45` (so in-flight requests drain for up to 30 s and volumes sync cleanly before exit)
- `LimitNOFILE=65536` and systemd filesystem/syscall sandboxing

Enable, start, and inspect the service:

```bash norun: requires root privileges and systemd host
sudo cp deploy/systemd/awanfs.service /etc/systemd/system/awanfs.service
sudo systemctl daemon-reload
sudo systemctl enable --now awanfs
sudo systemctl status awanfs
sudo journalctl -u awanfs -f
```

## Windows Service

On Windows, `awanfs.exe service` registers and controls a native Windows Service Control Manager (SCM) service named `awanfs`. All `service` subcommands require an **elevated Administrator** PowerShell or Command Prompt.

### 1. Prepare configuration or environment variables

Generate a starter configuration file (optional if you pass `AWANFS_ACCESS_KEY` / `AWANFS_SECRET_KEY` environment variables instead):

```powershell norun: requires Administrator PowerShell to write under C:\ProgramData\awanfs
New-Item -ItemType Directory -Force -Path C:\ProgramData\awanfs\data | Out-Null
.\awanfs.exe init-config --profile production | Set-Content -Encoding utf8 C:\ProgramData\awanfs\awanfs.toml
```

### 2. Register, start, and manage the service

`service install` forwards every server flag (`--port`, `--listen`, `--data-dir`, `--config`, `--cert`, `--key`, `--client-ca`, `--durability`, `--sse-master-key-file`, `--allow-anonymous`, and any other `awanfs` options), resolving relative paths to absolute paths:

```powershell norun: requires elevated Administrator privileges and Windows SCM registration (verified in windows-service.yml)
awanfs.exe service install --port 9000 --data-dir C:\ProgramData\awanfs\data --config C:\ProgramData\awanfs\awanfs.toml
awanfs.exe service start
awanfs.exe service status
awanfs.exe service stop
awanfs.exe service uninstall
```

What `service install` sets up automatically:

- **Account and recovery:** Registers service `awanfs` under the `NT SERVICE\awanfs` virtual account with `AutoStart` at boot and `Restart` recovery on failure.
- **ACLs:** Creates `%ProgramData%\awanfs\logs` and grants `NT SERVICE\awanfs` read/write ACLs on `%ProgramData%\awanfs\logs` and `--data-dir`, plus read ACLs on `--config`, `--cert`, `--key`, `--client-ca`, `--sse-master-key-file`, and `--sse-kms-keys-file`.
- **Environment variables:** Any `AWANFS_*` or `S3_*` variables present in your shell at `service install` time (such as `AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`) are persisted for the service.
- **Logs:** Lifecycle events, listening addresses, errors, and `"clean shutdown"` are written to `%ProgramData%\awanfs\logs\awanfs-service.log` and the Windows Event Log (`Application`, source `awanfs`).
- **Uninstall:** `service uninstall` stops and removes the SCM registration while leaving `--data-dir` and logs intact.

On Linux and macOS, `awanfs service ...` prints `awanfs service is only supported on Windows` and exits `2`.
