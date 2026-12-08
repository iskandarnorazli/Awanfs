# Configure TLS and Client Certificates (mTLS)

Enable native HTTPS with `rustls` (`HTTP/1.1` and `HTTP/2` via ALPN), add an optional plain-HTTP listener during migration, enforce mutual TLS client certificates mapped to IAM users, and rotate certificates without restarting the server.

## 1. Prepare PEM Certificate and Private Key

`awanfs` reads PEM-encoded X.509 certificate chains (`--cert`) and PEM-encoded private keys (`--key`) in `PKCS#8`, `RSA` (PKCS#1), or `ECDSA` format.

For local testing or internal networks, generate a self-signed certificate with Subject Alternative Names (SANs) matching every hostname and IP clients connect to:

```bash norun: generates local self-signed TLS keypair with SANs
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -days 365 -nodes \
  -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1,DNS:localhost"
chmod 600 key.pem
```

For production, obtain a certificate chain (`fullchain.pem`) and private key (`privkey.pem`) from your internal CA or ACME client, and keep key permissions restricted to the service owner (`chmod 600` on Linux/macOS, or owner-only read ACLs on Windows):

```powershell norun: restricts TLS private key NTFS ACLs on Windows
icacls key.pem /inheritance:r /grant:r "$($env:USERNAME):(R)"
```

## 2. Start `awanfs` with HTTPS

Pass `--cert` (`AWANFS_TLS_CERT`) and `--key` (`AWANFS_TLS_KEY`) to serve HTTPS on `--port` (default `9000`).

On Linux or macOS:

```bash norun: blocking foreground server command
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret \
  awanfs --listen 0.0.0.0 --port 9000 --data-dir /var/lib/awanfs \
  --cert /etc/awanfs/cert.pem --key /etc/awanfs/key.pem
```

On Windows (PowerShell):

```powershell norun: blocking foreground server command on Windows
$env:AWANFS_ACCESS_KEY="s3admin"; $env:AWANFS_SECRET_KEY="s3secret"; .\awanfs.exe --listen 0.0.0.0 --port 9000 --data-dir C:\ProgramData\awanfs\data --cert C:\ProgramData\awanfs\cert.pem --key C:\ProgramData\awanfs\key.pem
```

Once `--cert` and `--key` are set, `--port` accepts TLS connections only and rejects plain HTTP. To keep a plain HTTP listener open on another port while migrating clients, pass `--http-port <port>`:

```bash norun: blocking foreground server command with migration HTTP port
AWANFS_ACCESS_KEY=s3admin AWANFS_SECRET_KEY=s3secret \
  awanfs --listen 127.0.0.1 --port 9443 --http-port 9000 --data-dir ./s3-data \
  --cert /etc/awanfs/cert.pem --key /etc/awanfs/key.pem
```

Note that `--profile production` refuses to start when TLS is disabled or when `--http-port` is active alongside TLS.

## 3. Enable Mutual TLS (mTLS) with IAM Mapping

Client certificates authenticate callers by matching a verified certificate's `URI` Subject Alternative Name against `client_cert_uri` in your `--config` TOML file:

1. Add `client_cert_uri` to the user record in `awanfs.toml`:

   ```toml norun: IAM user with SPIFFE URI SAN mapped to client certificate
   [[users]]
   name = "writer"
   access_key = "AKWRITEREXAMPLE"
   secret_key = "replace-with-a-32-byte-random-secret"
   client_cert_uri = "spiffe://example.org/ns/app/sa/writer"
   policy = '''{"Statement": [{"Effect": "Allow", "Action": "s3:*",
                               "Resource": ["arn:aws:s3:::app-data", "arn:aws:s3:::app-data/*"]}]}'''
   ```

   Each `client_cert_uri` may appear on at most one user; a duplicate URI stops startup with exit code `2`.

2. Start the server with `--client-ca` (`AWANFS_CLIENT_CA`) and optionally `--client-cert` (`AWANFS_CLIENT_CERT`):

   ```bash norun: blocking foreground mTLS server command
   awanfs --config /etc/awanfs/awanfs.toml --data-dir /var/lib/awanfs \
     --cert /etc/awanfs/cert.pem --key /etc/awanfs/key.pem \
     --client-ca /etc/awanfs/ca.pem --client-cert required
   ```

How client certificate verification behaves:

- **`--client-cert optional` (default):** Clients that present a valid certificate authenticate as the mapped `client_cert_uri` user without needing a SigV4 signature; clients that present no certificate fall back to SigV4 (or anonymous access if `--allow-anonymous` is set).
- **`--client-cert required`:** Every TLS connection without a verified client certificate fails during the TLS handshake.
- **Rejected certificates:** Expired certificates, certificates signed by an untrusted CA, and certificates missing the `clientAuth` extended key usage fail the TLS handshake.
- **Authorization mismatches:** A verified certificate whose URI SAN matches no `client_cert_uri` in `--config`, or an HTTP request carrying a SigV4 signature for a different user than the certificate names, receives `403 AccessDenied`.
- Both `--client-ca` and `--client-cert` require `--cert` and `--key`.

## 4. Reload Certificates Without Restarting

`awanfs` checks the modification timestamps of `--cert`, `--key`, and `--client-ca` every `60 s` on both Linux and Windows, and swaps in updated files for new TLS handshakes automatically.

On Linux and macOS, you can trigger an immediate reload after replacing certificate or CA files by sending `SIGHUP`:

```bash norun: requires running awanfs process PID and renewed PEM files
sudo kill -HUP "$(pidof awanfs)"
```

If a renewed file is malformed or unreadable at reload time, `awanfs` logs the error to stderr and keeps serving with the previous valid certificate or CA bundle.

## 5. Verify TLS End to End

Replace `<endpoint>` with `https://127.0.0.1:9000` (or your server URL; the CI doc runner substitutes the local TLS server URL and generates `../cert.pem` in the parent of the block's working directory, whereas local runs pass the path where you created `cert.pem`, such as `./cert.pem` or `/etc/awanfs/cert.pem`). Verify readiness and round-trip an object over HTTPS:

### Linux (bash)

```bash run id=howto-tls-linux needs=tls os=linux
printf 'hello awanfs\n' > hello.txt
export AWS_ACCESS_KEY_ID=s3admin
export AWS_SECRET_ACCESS_KEY=s3secret
export AWS_DEFAULT_REGION=us-east-1
export AWS_CA_BUNDLE=../cert.pem

curl -sf --cacert ../cert.pem <endpoint>/_awanfs/health/ready
aws --endpoint-url <endpoint> s3 mb s3://tls-guide-bkt
aws --endpoint-url <endpoint> s3 cp hello.txt s3://tls-guide-bkt/hello.txt
aws --endpoint-url <endpoint> s3 cp s3://tls-guide-bkt/hello.txt hello-tls.out
cmp -s hello.txt hello-tls.out
aws --endpoint-url <endpoint> s3 rm s3://tls-guide-bkt/hello.txt
aws --endpoint-url <endpoint> s3 rb s3://tls-guide-bkt
```

### Windows (PowerShell)

```powershell run id=howto-tls-windows needs=tls os=windows
"hello awanfs" | Set-Content -NoNewline hello.txt
$env:AWS_ACCESS_KEY_ID = "s3admin"
$env:AWS_SECRET_ACCESS_KEY = "s3secret"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:AWS_CA_BUNDLE = "..\cert.pem"
curl.exe -sf --cacert ..\cert.pem <endpoint>/_awanfs/health/ready
aws --endpoint-url <endpoint> s3 mb s3://tls-guide-bkt
aws --endpoint-url <endpoint> s3 cp hello.txt s3://tls-guide-bkt/hello.txt
aws --endpoint-url <endpoint> s3 cp s3://tls-guide-bkt/hello.txt hello-tls.out
fc.exe /b hello.txt hello-tls.out
aws --endpoint-url <endpoint> s3 rm s3://tls-guide-bkt/hello.txt
aws --endpoint-url <endpoint> s3 rb s3://tls-guide-bkt
```

See [Server Settings](../reference/settings.md) for all TLS flags and [Configuration](../configuration.md) for `--profile production` rules.
