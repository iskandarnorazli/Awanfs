# Tutorial: First Secured Server

This tutorial takes you from an empty directory to a running, TLS-secured AwanFS server whose buckets and objects survive a restart and whose health, metrics, and request logs you can inspect directly.

## Step 1: Obtain `awanfs`

You can build `awanfs` from source today, run it inside a container, or install a tagged release binary from GitHub Releases.

### Build from source (works on this checkout)

From the repository root, compile the release binary with Cargo (see [Quickstart & Testing](quickstart.md) for the full test suite and release target matrix):

```bash norun: release build covered in quickstart.md
cargo build --locked --release --manifest-path server/Cargo.toml
```

This produces `./server/target/release/awanfs` on Linux and macOS, or `.\server\target\release\awanfs.exe` on Windows.

### Container image or release installer

If you have Docker, build and run the Distroless image from the repository [`Dockerfile`](../Dockerfile) with a persistent volume mounted at `/data`:

```bash norun: requires container daemon and local docker build
docker build -t awanfs .
docker run --rm -p 9000:9000 -v awanfs-data:/data -e AWANFS_ACCESS_KEY=s3admin -e AWANFS_SECRET_KEY=s3secret awanfs
```

Or install a tagged release directly with the standalone installer scripts, which fetch the matching archive and verify its `.sha256` checksum:

```bash norun: downloads and installs release binary from GitHub
curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh
```

```powershell norun: downloads and installs release binary from GitHub
irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex
```

## Step 2: Configure Credentials and Start the Server

By default, `awanfs` refuses to start without authentication credentials (exiting with code `2`). Set a static root key pair through `AWANFS_ACCESS_KEY` and `AWANFS_SECRET_KEY`, bind `127.0.0.1:9000`, and pass `--data-dir` so buckets, manifests, and needle volumes persist on disk instead of staying in memory.

### Linux (bash)

In terminal 1, export the root key pair and start `awanfs` in the foreground:

```bash norun: blocking foreground server process; run_doc_examples.py manages the page server
export AWANFS_ACCESS_KEY=s3admin
export AWANFS_SECRET_KEY=s3secret
./server/target/release/awanfs --listen 127.0.0.1 --port 9000 --data-dir ./s3-data
```

### Windows (PowerShell)

In terminal 1, set the root credentials in the environment and launch `awanfs.exe`:

```powershell norun: blocking foreground server process; run_doc_examples.py manages the page server
$env:AWANFS_ACCESS_KEY = "s3admin"
$env:AWANFS_SECRET_KEY = "s3secret"
.\server\target\release\awanfs.exe --listen 127.0.0.1 --port 9000 --data-dir .\s3-data
```

Leave terminal 1 running. Open a second terminal in a clean client working folder (for example `mkdir work && cd work`) for the remaining steps.

## Step 3: Create a Bucket, Store an Object, and Fetch It Back

In terminal 2, configure matching `AWS_*` credentials for the `aws` CLI, create a local file `note.txt` before uploading it, create a bucket named `tutorial-bkt` (S3 bucket names must be `3` to `63` characters), upload `note.txt`, download it to `note.out`, and compare the bytes. Replace `<endpoint>` with `http://127.0.0.1:9000` (or `https://127.0.0.1:9000` after TLS is enabled in Step 4).

### Linux (bash)

```bash run id=tutorial-linux-s3 needs=server os=linux
export AWS_ACCESS_KEY_ID=s3admin
export AWS_SECRET_ACCESS_KEY=s3secret
export AWS_DEFAULT_REGION=us-east-1
if [ -f ../cert.pem ]; then export AWS_CA_BUNDLE=../cert.pem; fi

printf 'hello awanfs\n' > note.txt
aws --endpoint-url <endpoint> s3 mb s3://tutorial-bkt
aws --endpoint-url <endpoint> s3 cp note.txt s3://tutorial-bkt/note.txt
aws --endpoint-url <endpoint> s3 cp s3://tutorial-bkt/note.txt note.out
cmp -s note.txt note.out
```

### Windows (PowerShell)

```powershell run id=tutorial-windows-s3 needs=server os=windows
$env:AWS_ACCESS_KEY_ID = "s3admin"
$env:AWS_SECRET_ACCESS_KEY = "s3secret"
$env:AWS_DEFAULT_REGION = "us-east-1"
if (Test-Path ..\cert.pem) { $env:AWS_CA_BUNDLE = "..\cert.pem" }
"hello awanfs" | Set-Content -NoNewline -Path note.txt
aws --endpoint-url <endpoint> s3 mb s3://tutorial-bkt
aws --endpoint-url <endpoint> s3 cp note.txt s3://tutorial-bkt/note.txt
aws --endpoint-url <endpoint> s3 cp s3://tutorial-bkt/note.txt note.out
fc.exe /b note.txt note.out
```

Both `cmp -s` (Linux) and `fc.exe /b` (Windows) exit `0` only when the downloaded object matches `note.txt` byte-for-byte.

## Step 4: Secure the Server with TLS

Passing `--cert` (`AWANFS_TLS_CERT`) and `--key` (`AWANFS_TLS_KEY`) switches `awanfs` to serve HTTPS only (HTTP/1.1 and HTTP/2 via `rustls`), rejecting plain HTTP connections on `--port` unless `--http-port` is also passed. Both files must be PEM-encoded (X.509 certificate chain in `--cert`; PKCS#8, RSA PKCS#1, or ECDSA private key in `--key`).

Generate a local self-signed certificate and private key outside your client folder (`../cert.pem` and `../key.pem`) with Subject Alternative Names for `127.0.0.1` and `localhost`, and restrict permissions on the private key on Linux/macOS:

```bash norun: generates local self-signed TLS certificate and private key
openssl req -x509 -newkey rsa:2048 -keyout ../key.pem -out ../cert.pem -days 30 -nodes -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1,DNS:localhost"
chmod 600 ../key.pem
```

On Windows, OpenSSL bundled with Git for Windows (`openssl.exe`) creates the same PEM pair (`..\key.pem` and `..\cert.pem`) without `chmod`.

Stop the HTTP server in terminal 1 with `Ctrl-C`, then start it again with `--cert` and `--key` pointing to the generated PEM files and the same `--data-dir`:

```bash norun: blocking foreground TLS server command
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./server/target/release/awanfs --listen 127.0.0.1 --port 9000 --data-dir ./s3-data --cert ../cert.pem --key ../key.pem
```

```powershell norun: blocking foreground TLS server command
$env:AWANFS_ACCESS_KEY = "s3admin"; $env:AWANFS_SECRET_KEY = "s3secret"; .\server\target\release\awanfs.exe --listen 127.0.0.1 --port 9000 --data-dir .\s3-data --cert ..\cert.pem --key ..\key.pem
```

In terminal 2, verify that the `https://` endpoint answers readiness checks and S3 requests when clients trust `../cert.pem`:

### Linux (bash)

```bash run id=tutorial-linux-tls needs=tls os=linux
case "<endpoint>" in https://*) ;; *) echo "expected https endpoint, got <endpoint>" >&2; exit 1 ;; esac
curl -sf --cacert ../cert.pem <endpoint>/_awanfs/health/ready
aws --endpoint-url <endpoint> --ca-bundle ../cert.pem s3 ls s3://tutorial-bkt/
aws --endpoint-url <endpoint> --ca-bundle ../cert.pem s3api head-object --bucket tutorial-bkt --key note.txt
```

### Windows (PowerShell)

```powershell run id=tutorial-windows-tls needs=tls os=windows
if ("<endpoint>" -notlike "https://*") { throw "expected https endpoint, got <endpoint>" }
curl.exe -sf --cacert ..\cert.pem <endpoint>/_awanfs/health/ready
aws --endpoint-url <endpoint> --ca-bundle ..\cert.pem s3 ls s3://tutorial-bkt/
aws --endpoint-url <endpoint> --ca-bundle ..\cert.pem s3api head-object --bucket tutorial-bkt --key note.txt
```

## Step 5: Verify Persistence Across Restarts and Inspect Observability

### Confirm data survives a clean restart

Because `awanfs` runs with `group` durability by default and stores bucket records and needle payloads inside `--data-dir`, a clean shutdown (`Ctrl-C` or `SIGTERM` on Linux/macOS; `Ctrl-C` or `Ctrl-Break` on Windows) flushes volumes and exits `0`. Restarting with the same `--data-dir` replays `buckets.manifest` and volume headers so previously stored objects remain readable:

```bash norun: requires stopping and restarting the foreground server process
# Terminal 1: press Ctrl-C, then restart with the same --data-dir and TLS files
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret ./server/target/release/awanfs --listen 127.0.0.1 --port 9000 --data-dir ./s3-data --cert ../cert.pem --key ../key.pem

# Terminal 2: read back the object written before the restart
aws --endpoint-url https://127.0.0.1:9000 --ca-bundle ../cert.pem s3 cp s3://tutorial-bkt/note.txt note-after-restart.out
cmp -s note.txt note-after-restart.out
```

```powershell norun: requires stopping and restarting the foreground server process
# Terminal 1: press Ctrl-C, then restart with the same --data-dir and TLS files
$env:AWANFS_ACCESS_KEY = "s3admin"; $env:AWANFS_SECRET_KEY = "s3secret"; .\server\target\release\awanfs.exe --listen 127.0.0.1 --port 9000 --data-dir .\s3-data --cert ..\cert.pem --key ..\key.pem

# Terminal 2: read back the object written before the restart
aws --endpoint-url https://127.0.0.1:9000 --ca-bundle ..\cert.pem s3 cp s3://tutorial-bkt/note.txt note-after-restart.out
fc.exe /b note.txt note-after-restart.out
```

### Check health endpoints, Prometheus metrics, and stderr logs

AwanFS exposes unauthenticated `/_awanfs/health/live`, `/_awanfs/health/ready`, and `/_awanfs/metrics` endpoints (move them off the S3 port onto a plain-HTTP admin address with `--admin-listen 127.0.0.1:9001` if you want `awanfs status` or scrapers isolated from S3 traffic):

```bash run id=tutorial-linux-observe needs=server os=linux
curl -sf --cacert ../cert.pem <endpoint>/_awanfs/health/live
curl -sf --cacert ../cert.pem <endpoint>/_awanfs/health/ready
curl -sf --cacert ../cert.pem <endpoint>/_awanfs/metrics | grep -E "^awanfs_(ready|build_info|objects_total|volumes_open)"
```

```powershell run id=tutorial-windows-observe needs=server os=windows
curl.exe -sf --cacert ..\cert.pem <endpoint>/_awanfs/health/live
curl.exe -sf --cacert ..\cert.pem <endpoint>/_awanfs/health/ready
$metrics = (curl.exe -sf --cacert ..\cert.pem <endpoint>/_awanfs/metrics | Out-String)
if ($metrics -notmatch "awanfs_ready 1") { throw "expected awanfs_ready 1" }
if ($metrics -notmatch "awanfs_objects_total") { throw "missing awanfs_objects_total" }
if ($metrics -notmatch "awanfs_volumes_open") { throw "missing awanfs_volumes_open" }
```

In terminal 1, `awanfs` emits one structured JSON request log line per S3 call on stderr by default (set `AWANFS_LOG=off` to disable it, or `--access-log <file>` for Amazon S3 access log format):

```json norun: sample stderr JSON request log line emitted by default
{"ts_ms":1733572800123,"level":"info","request_id":"000000000000000100000001","method":"PUT","operation":"PutObject","bucket":"tutorial-bkt","key":"note.txt","status":200,"bytes_in":13,"bytes_out":0,"duration_us":420}
```

## Working Server Verified

At this point you have a running `awanfs` server listening over TLS on `127.0.0.1:9000`, enforcing SigV4 authentication, storing durable volumes and bucket metadata under `--data-dir`, serving `/_awanfs/health/live`, `/_awanfs/health/ready`, and `/_awanfs/metrics`, and recording JSON request logs on stderr. When you are ready to harden keys, enable `--profile production`, or configure systemd, Windows Service, or snapshots, see [Configuration](configuration.md) and [Operations & Deployment](operations.md).
