# Configure Server-Side Encryption (SSE-S3, SSE-KMS) and Rotate Keys

Configure local 256-bit master keys for SSE-S3 (`AES256`) and SSE-KMS (`aws:kms`), enable bucket default encryption, and rotate the SSE-S3 master key without downtime.

For customer-provided encryption keys (SSE-C), pass `x-amz-server-side-encryption-customer-*` headers over TLS (or enable `--allow-ssec-over-http` behind a TLS-terminating proxy).

## 1. Generate Local 256-Bit Keys

### SSE-S3 master key file (`--sse-master-key-file`)

`--sse-master-key-file` (`AWANFS_SSE_MASTER_KEY_FILE`) accepts three 256-bit key formats: `64` hex characters per line, `44`-character base64 (for 256 bits) per line (with `#` comments and blank lines allowed), or `32` raw bytes as a single legacy key file. Duplicate keys in the file are refused at startup.

On Linux or macOS, create `/etc/awanfs`, generate a key file, and lock its permissions to owner-only (`0600`):

```bash norun: generates local SSE-S3 master key file on Unix
sudo mkdir -p /etc/awanfs
python3 -c 'import secrets; print(secrets.token_hex(32))' | sudo tee /etc/awanfs/master.key >/dev/null
sudo chmod 600 /etc/awanfs/master.key
```

You can also generate the 64-character hex string with `head -c 32 /dev/urandom | xxd -p -c 64`. On Unix, `awanfs` refuses to start if `--sse-master-key-file` or `--sse-kms-keys-file` is readable or writable by group or others.

On Windows (PowerShell 5.1 and PowerShell 7+), generate a 256-bit hex key using the OS cryptographic RNG and restrict NTFS permissions to the current administrator and the Windows service account (`NT SERVICE\awanfs`):

```powershell norun: requires Administrator PowerShell to write under C:\ProgramData\awanfs
New-Item -ItemType Directory -Force -Path C:\ProgramData\awanfs | Out-Null
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = New-Object byte[] 32
$rng.GetBytes($bytes)
[System.BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant() | Set-Content -Encoding ascii -Path C:\ProgramData\awanfs\master.key
icacls C:\ProgramData\awanfs\master.key /inheritance:r /grant:r "$($env:USERNAME):(R)" "NT SERVICE\awanfs:(R)"
```

### SSE-KMS keys file (`--sse-kms-keys-file`)

`--sse-kms-keys-file` (`AWANFS_SSE_KMS_KEYS_FILE`) reads a TOML `[keys]` table mapping key IDs to a 256-bit key string or a multi-key rotation array (`64` hex characters or `44`-character base64 for 256 bits; the first key in an array wraps new writes while older keys remain active for decryption):

```toml norun: SSE-KMS local key store example with rotation array
[keys]
"prod-data-key" = [
  "1111111111111111111111111111111111111111111111111111111111111111",
  "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
]
"analytics-key" = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
```

The KMS keys file reloads automatically within 60 s of a change, or immediately on `SIGHUP` (`#860`). Lock permissions on Linux/macOS with `chmod 600 /etc/awanfs/kms-keys.toml` (or `icacls` on Windows). For external HSM/KMS deployments, build with `--features kms-external` (`#899`) and configure `--sse-kms-provider kmip` (pure-Rust OASIS KMIP 2.1 over TLS 1.3 mTLS) or `--sse-kms-provider helper-rpc` (out-of-process `0600` Unix socket, Windows named pipe, or mTLS helper; see [Server Settings](../reference/settings.md)).

## 2. Start `awanfs` with Key Files

Pass either or both key flags at startup.

On Linux or macOS:

```bash norun: blocking foreground server with SSE-S3 and SSE-KMS enabled
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret \
  awanfs --data-dir /var/lib/awanfs \
  --sse-master-key-file /etc/awanfs/master.key \
  --sse-kms-keys-file /etc/awanfs/kms-keys.toml
```

On Windows (PowerShell):

```powershell norun: blocking foreground server with SSE-S3 and SSE-KMS enabled on Windows
$env:AWANFS_ACCESS_KEY="s3admin"; $env:AWANFS_SECRET_KEY="s3secret"; .\awanfs.exe --data-dir C:\ProgramData\awanfs\data --sse-master-key-file C:\ProgramData\awanfs\master.key --sse-kms-keys-file C:\ProgramData\awanfs\kms-keys.toml
```

Without `--sse-master-key-file`, requests requiring SSE-S3 (`AES256`) return `501 NotImplemented`. Without `--sse-kms-keys-file` (or an external `--sse-kms-provider`), requests requiring SSE-KMS (`aws:kms`) return `501 NotImplemented`.

## 3. Enable Bucket Default Encryption and Encrypt Objects

Once `--sse-master-key-file` is active, enable default `AES256` encryption on a bucket so every new `PutObject` is wrapped automatically without per-request headers:

```bash norun: example command against a running SSE-enabled server
aws --endpoint-url http://127.0.0.1:9000 s3api put-bucket-encryption --bucket app-data \
  --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
```

For `aws:kms` bucket default encryption or per-object writes, specify `SSEAlgorithm: "aws:kms"` and a `KMSMasterKeyID` matching `[keys]` in `--sse-kms-keys-file` (creating sample input files first):

```bash norun: example per-object SSE-S3 and SSE-KMS uploads
printf 'sample-sse-s3' > item1.bin
printf 'sample-sse-kms' > item2.bin

aws --endpoint-url http://127.0.0.1:9000 s3api put-object --bucket app-data --key item1.bin --body item1.bin \
  --server-side-encryption AES256

aws --endpoint-url http://127.0.0.1:9000 s3api put-object --bucket app-data --key item2.bin --body item2.bin \
  --server-side-encryption aws:kms --ssekms-key-id prod-data-key
```

## 4. Rotate the SSE-S3 Master Key Without Downtime

Each SSE-S3 object stores a random per-object DEK wrapped under the primary master key using `TAG_SSE` mode 2 version 3 (`AWE2`, `#881`; legacy v1 and v2 remain read-compatible) with an 8-byte key fingerprint bound into the object-specific wrap AAD (`#598`, `#881`). Because `awanfs` checks the fingerprint against every key in `--sse-master-key-file`, you can rotate keys without losing access to existing objects:

1. **Generate the new 256-bit key** (64 hex chars or 44-char base64) and **prepend it as the first line** of `master.key`, keeping the previous key(s) on the lines below:

   ```text
   # First line wraps all new writes; lower lines remain active for reads.
   <new-64-hex-key>
   <previous-64-hex-key>
   ```

2. **Restart `awanfs` cleanly** so it loads the updated key list. New uploads now wrap DEKs with the new primary key while existing v1, v2, and v3 objects continue decrypting transparently.
3. **Re-encrypt existing objects** onto the new primary key with `CopyObject`:

   ```bash norun: re-encrypts an existing object under the new primary master key
   aws --endpoint-url http://127.0.0.1:9000 s3api copy-object \
     --bucket app-data --key item1.bin \
     --copy-source app-data/item1.bin \
     --metadata-directive COPY \
     --server-side-encryption AES256
   ```

4. **Retire the old key:** Once every object encrypted under the old key has been re-encrypted (or deleted), remove the old key line from `master.key` and restart `awanfs`.

## 5. Verify SSE-S3 End to End

Replace `<endpoint>` with `http://127.0.0.1:9000` (or your SSE-enabled server URL; the doc runner substitutes the local SSE test server URL automatically).

### Linux (bash)

```bash run id=howto-sse-linux needs=sse os=linux
printf 'hello awanfs\n' > hello.txt
export AWS_ACCESS_KEY_ID=s3admin
export AWS_SECRET_ACCESS_KEY=s3secret
export AWS_DEFAULT_REGION=us-east-1

aws --endpoint-url <endpoint> s3 mb s3://sse-guide-bkt
aws --endpoint-url <endpoint> s3api put-bucket-encryption --bucket sse-guide-bkt \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
aws --endpoint-url <endpoint> s3api get-bucket-encryption --bucket sse-guide-bkt

aws --endpoint-url <endpoint> s3api put-object --bucket sse-guide-bkt --key default.txt --body hello.txt
aws --endpoint-url <endpoint> s3api put-object --bucket sse-guide-bkt --key explicit.txt --body hello.txt --server-side-encryption AES256
aws --endpoint-url <endpoint> s3api head-object --bucket sse-guide-bkt --key default.txt | grep -q '"ServerSideEncryption": "AES256"'

aws --endpoint-url <endpoint> s3api copy-object --bucket sse-guide-bkt --key default.txt \
  --copy-source sse-guide-bkt/default.txt --metadata-directive COPY --server-side-encryption AES256
aws --endpoint-url <endpoint> s3api get-object --bucket sse-guide-bkt --key default.txt default.out
cmp -s hello.txt default.out

aws --endpoint-url <endpoint> s3api delete-object --bucket sse-guide-bkt --key default.txt
aws --endpoint-url <endpoint> s3api delete-object --bucket sse-guide-bkt --key explicit.txt
aws --endpoint-url <endpoint> s3 rb s3://sse-guide-bkt
```

### Windows (PowerShell)

```powershell run id=howto-sse-windows needs=sse os=windows
"hello awanfs" | Set-Content -NoNewline hello.txt
$env:AWS_ACCESS_KEY_ID = "s3admin"
$env:AWS_SECRET_ACCESS_KEY = "s3secret"
$env:AWS_DEFAULT_REGION = "us-east-1"
aws --endpoint-url <endpoint> s3 mb s3://sse-guide-bkt
'{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}' | Set-Content -Encoding ascii sse-config.json
aws --endpoint-url <endpoint> s3api put-bucket-encryption --bucket sse-guide-bkt --server-side-encryption-configuration file://sse-config.json
aws --endpoint-url <endpoint> s3api get-bucket-encryption --bucket sse-guide-bkt
aws --endpoint-url <endpoint> s3api put-object --bucket sse-guide-bkt --key default.txt --body hello.txt
aws --endpoint-url <endpoint> s3api put-object --bucket sse-guide-bkt --key explicit.txt --body hello.txt --server-side-encryption AES256
$headJson = (aws --endpoint-url <endpoint> s3api head-object --bucket sse-guide-bkt --key default.txt | Out-String)
if ($headJson -notmatch '"ServerSideEncryption":\s*"AES256"') { throw "missing AES256 ServerSideEncryption header" }
aws --endpoint-url <endpoint> s3api copy-object --bucket sse-guide-bkt --key default.txt --copy-source sse-guide-bkt/default.txt --metadata-directive COPY --server-side-encryption AES256
aws --endpoint-url <endpoint> s3api get-object --bucket sse-guide-bkt --key default.txt default.out
fc.exe /b hello.txt default.out
aws --endpoint-url <endpoint> s3api delete-object --bucket sse-guide-bkt --key default.txt
aws --endpoint-url <endpoint> s3api delete-object --bucket sse-guide-bkt --key explicit.txt
aws --endpoint-url <endpoint> s3 rb s3://sse-guide-bkt
```

Always back up `master.key` and `kms-keys.toml` separately from `--data-dir` snapshots (see [Backup and Restore](backup.md)): objects encrypted with SSE-S3 or SSE-KMS cannot be decrypted without their key files.

## 6. External KMS / HSM Integration (`--features kms-external`)

For deployments that keep KEKs in an external HSM or KMS instead of a local key file (`#899`), build `awanfs` with `--features kms-external` (default builds refuse `--sse-kms-provider helper-rpc` and `--sse-kms-provider kmip` at startup with exit code 2).

### Native KMIP 2.1 (`--sse-kms-provider kmip`)

Connects directly to any OASIS KMIP 2.1 server or HSM over strict TLS 1.3 mutual TLS (`--sse-kms-tls-ca`, `--sse-kms-tls-cert`, `--sse-kms-tls-key` with mode `0600` on Unix):

```bash norun: starts awanfs against a KMIP 2.1 HSM over TLS 1.3 mTLS
awanfs --profile production \
  --data-dir /var/lib/awanfs \
  --cert /etc/awanfs/server.pem --key /etc/awanfs/server.key \
  --admin-listen 127.0.0.1:9001 \
  --sse-kms-provider kmip \
  --sse-kms-endpoint 10.0.0.20:5696 \
  --sse-kms-tls-server-name hsm.internal \
  --sse-kms-tls-ca /etc/awanfs/kms-ca.pem \
  --sse-kms-tls-cert /etc/awanfs/kms-client.pem \
  --sse-kms-tls-key /etc/awanfs/kms-client.key \
  --sse-kms-kmip-cipher aes-gcm
```

- `--sse-kms-kmip-cipher` selects `aes-gcm` (default; binds the 32-byte AAD digest via KMIP GCM AAD with 96-bit HSM-generated IVs) or `aes-kwp` (RFC 5649 AES-256-KWP wrapping `aad_digest || dek`). Unwrap always follows the stored object envelope, so changing the cipher across restarts remains read-compatible.
- At startup `awanfs` runs KMIP `DiscoverVersions` (`2.1`) and exits with code 2 before serving traffic if the server is unreachable or does not advertise KMIP 2.1.
- On KEK rotation, KMIP `Locate` + `GetAttributes` automatically selects the `Active` symmetric key with the newest `ActivationDate` for new writes while older objects decrypt under their stored key UUID.

### Out-of-process Helper RPC (`--sse-kms-provider helper-rpc`)

For cloud KMS SDKs (AWS KMS, GCP KMS, Azure Key Vault, Vault Transit) or vendor C PKCS#11 modules, run a separate helper process speaking the 4-byte length-prefixed JSON v1 protocol over a `0600` Unix domain socket (`unix:///run/awanfs/kms.sock`), a Windows named pipe (`pipe://\\.\pipe\awanfs-kms`), or TLS 1.3 mTLS (`mtls://10.0.0.21:8443`). Plaintext `tcp://` and `http://` endpoints are refused. See `deploy/kms-helper-local/` for a reference helper implementation and wire specification.

### DEK Lease Cache, Production Guard, and Sandbox

- **DEK lease cache:** `--sse-kms-cache-ttl` (default `60s`, max `300s`, `0s` disables) and `--sse-kms-cache-max-entries` (default `4096`, max `65536`) bound in-memory unwrapped DEKs by monotonic clock and per-key revocation epoch. Any `KeyRevoked` / `KeyDisabled` response immediately evicts and zeroizes all cached DEKs for that key ID; sending `SIGHUP` flushes and zeroizes the entire cache and reloads mTLS certificates.
- **`--profile production`:** Refuses `--sse-kms-keys-file` unless `--sse-kms-allow-local-file-in-production` is explicitly passed.
- **`--sandbox`:** Permits `unix://` helper sockets and literal-IP `mtls://` / KMIP endpoints; non-IP KMS hostnames are refused under `--sandbox` because DNS resolution reads `/etc`.
- **Metrics:** `/_awanfs/metrics` exposes `awanfs_kms_requests_total`, `awanfs_kms_auth_failures_total`, `awanfs_kms_cache_hits_total`, `awanfs_kms_cache_misses_total`, `awanfs_kms_cache_evictions_total`, `awanfs_kms_cache_entries`, and `awanfs_kms_cache_bytes`.

