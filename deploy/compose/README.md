# AwanFS with Prometheus and Grafana

One command starts AwanFS, Prometheus scraping `/_awanfs/metrics` with the alert rules from
[`../prometheus/alerts.yml`](../prometheus/alerts.yml), and Grafana with the AwanFS dashboard
from [`../grafana/awanfs-dashboard.json`](../grafana/awanfs-dashboard.json) (#656).

```
cp deploy/compose/.env.example deploy/compose/.env    # then change the secrets in .env
docker compose -f deploy/compose/docker-compose.yml up -d
docker compose -f deploy/compose/docker-compose.yml down       # add -v to delete the data too
```

- S3 on <http://127.0.0.1:9000> with the keys from `.env`.
- Prometheus on <http://127.0.0.1:9090>; the alerts are under Alerts.
- Grafana on <http://127.0.0.1:3000> (admin and the password from `.env`); the dashboard is in
  the AwanFS folder.

`AWANFS_TAG` pins the AwanFS image (default `latest`); Prometheus and Grafana are pinned by
version in `docker-compose.yml`. The `docker.yml` workflow starts this stack on every change
to `deploy/` and checks that metrics are scraped and the dashboard is loaded.
