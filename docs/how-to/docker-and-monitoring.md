# Run in Docker and Monitor with Prometheus, Grafana, Logs, and Traces

Deploy `awanfs` in the hardened Distroless container image, run the bundled Prometheus and Grafana observability stack, isolate `/_awanfs/*` admin endpoints, and enable S3 access logs and OpenTelemetry tracing.

## 1. Build and Run with Docker

Build and run the Distroless image directly from the repository root:

```bash norun: docker build and foreground container run (verified in docker.yml)
docker build -t awanfs .
docker run --read-only --cap-drop=ALL --security-opt no-new-privileges --pids-limit 256 \
  -p 9000:9000 -v awanfs-data:/data -e AWANFS_ACCESS_KEY=mykey -e AWANFS_SECRET_KEY=mysecret awanfs
```

How [`Dockerfile`](../../Dockerfile) (built by [`.github/workflows/docker.yml`](../../.github/workflows/docker.yml)) runs the server:

- Uses `gcr.io/distroless/cc-debian12` as UID/GID `10001:10001` with no shell or package manager; all persistent writes stay inside `/data`.
- Sets `ENV AWANFS_LISTEN=0.0.0.0` and `ENTRYPOINT ["/usr/local/bin/awanfs", "--port", "9000", "--data-dir", "/data"]`. Because those flags are in `ENTRYPOINT`, `S3_PORT` and `S3_DATA_DIR` are overridden unless you replace `--entrypoint`.
- Sends `SIGTERM` on `docker stop`, draining in-flight requests and syncing volumes before exit.
- Because the Distroless image has no shell or `curl`, probe `http://127.0.0.1:9000/_awanfs/health/ready` from the host or orchestrator rather than an in-container `CMD-SHELL` healthcheck.

## 2. Run with Docker Compose (Standalone or Full Monitoring Stack)

For a minimal single-container Compose service, create `compose.yaml`:

```yaml norun: Docker Compose configuration snippet
services:
  awanfs:
    build: .
    container_name: awanfs
    read_only: true
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    pids_limit: 256
    ports:
      - "9000:9000"
    environment:
      - AWANFS_ACCESS_KEY=s3admin
      - AWANFS_SECRET_KEY=s3secret
    volumes:
      - awanfs_data:/data
    restart: unless-stopped

volumes:
  awanfs_data:
```

To launch AwanFS together with Prometheus (pre-loaded with [`deploy/prometheus/alerts.yml`](../../deploy/prometheus/alerts.yml)) and Grafana (pre-loaded with [`deploy/grafana/awanfs-dashboard.json`](../../deploy/grafana/awanfs-dashboard.json)), copy [`deploy/compose/.env.example`](../../deploy/compose/.env.example) to a local `.env` file in that folder and start [`deploy/compose/docker-compose.yml`](../../deploy/compose/docker-compose.yml):

```bash norun: requires container daemon and Docker Compose
cp deploy/compose/.env.example deploy/compose/.env
docker compose -f deploy/compose/docker-compose.yml up -d
```

See [`deploy/compose/README.md`](../../deploy/compose/README.md) for ports and credentials.

## 3. Health, Scrub, and Prometheus Endpoints

`awanfs` serves four unauthenticated admin endpoints (`_` cannot appear in an S3 bucket name, so they never shadow a bucket):

- `GET /_awanfs/health/live`: answers `200` (`live`) while the process is serving.
- `GET /_awanfs/health/ready`: answers `200` (`ready`), or `503` (`not ready: <reason>`) during recovery, shutdown, or when no volume is open.
- `GET /_awanfs/scrub`: returns a JSON report (`pass`, `checked`, `good`, `bad`, `duration_seconds`, `bad_needles`) of the latest background scrub pass.
- `GET /_awanfs/metrics`: exports all `awanfs_*` counters, gauges, and histograms in Prometheus text format `0.0.4` (including latency, volume usage, payload cache hits, disk/copy work counters, `awanfs_read_checksum_failures_total`, `awanfs_corrupt_needles_total`, `awanfs_scrub_pass_duration_seconds`, and `awanfs_log_lines_dropped_total`).

The full OpenAPI 3.1 contract lives in [`docs/admin-openapi.yaml`](../admin-openapi.yaml) and [Admin HTTP API](../reference/admin-api.md); all metric definitions live in [Prometheus Metrics](../reference/metrics.md).

To isolate `/_awanfs/*` off the public S3 listener, pass `--admin-listen 127.0.0.1:9001` (`AWANFS_ADMIN_LISTEN`): `/_awanfs/*` is then served only on that plain-HTTP address while the S3 ports answer `/_awanfs/*` with `404`. During shutdown, readiness turns to `503` on `--admin-listen` while S3 requests finish draining, and the admin listener closes last (`#631`).

## 4. Enable Access Logs and OpenTelemetry Traces

- **Per-request stderr JSON log (on by default):** Emits one JSON line per S3 call to stderr from a bounded background queue (`awanfs_log_lines_dropped_total` counts lines dropped if stderr blocks, so logging never stalls S3 requests). Set `AWANFS_LOG=off` to disable.
- **Amazon S3 access log (off by default):** Pass `--access-log /var/log/awanfs/access.log` (or `--access-log -` for stdout, or `AWANFS_ACCESS_LOG`) to write space-separated S3 server access log lines through a bounded 4,096-line queue. This is an operational log, not an audit record.
- **OpenTelemetry traces (off by default):** Pass `--otlp-endpoint http://collector:4318` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) to export a root span per request and child spans for volume writes and syncs over OTLP/HTTP JSON to Tempo, Jaeger, or an OpenTelemetry Collector. Incoming W3C `traceparent` headers continue the caller's trace.

## 5. Verify Admin Endpoints Against a Running Server

### Linux (bash)

```bash run id=howto-monitor-linux needs=server os=linux
curl -sf <endpoint>/_awanfs/health/live | grep -qx "live"
curl -sf <endpoint>/_awanfs/health/ready | grep -qx "ready"
curl -sf <endpoint>/_awanfs/scrub | grep -q '"bad_needles"'
curl -sf <endpoint>/_awanfs/metrics | grep -q "^awanfs_ready 1"
```

### Windows (PowerShell)

```powershell run id=howto-monitor-windows needs=server os=windows
$live = (curl.exe -sf <endpoint>/_awanfs/health/live | Out-String).Trim()
if ($live -ne "live") { throw "expected live, got $live" }
$ready = (curl.exe -sf <endpoint>/_awanfs/health/ready | Out-String).Trim()
if ($ready -ne "ready") { throw "expected ready, got $ready" }
$scrub = (curl.exe -sf <endpoint>/_awanfs/scrub | Out-String)
if ($scrub -notmatch '"bad_needles"') { throw "missing bad_needles in scrub JSON" }
$m = (curl.exe -sf <endpoint>/_awanfs/metrics | Out-String)
if ($m -notmatch "awanfs_ready 1") { throw "expected awanfs_ready 1" }
```
