# Deploying StreamForge on an Oracle Cloud Always Free VM

The whole stack (Kafka, PostgreSQL, Redis, Prometheus, four services and the dashboard) runs on
one VM with Docker Compose. Oracle's Always Free Ampere (ARM) VM has enough memory for all of it
at no cost. Only Caddy is exposed to the internet; it serves the dashboard, proxies the public
API and gets a free HTTPS certificate automatically.

```
Internet ──443──► Caddy (web) ──► order_service :8000   (/orders, /docs, /health)
                       │     └──► analytics_service :8003 (/analytics/summary)
                       └── React dashboard (static files)
   internal network only: kafka, postgres, redis, prometheus, payment_service, notification_service
```

## 1. Create the VM (about 10 minutes, in the Oracle Cloud console)

1. Sign up for Oracle Cloud Free Tier. Oracle asks for a card to verify identity; Always Free
   resources are not charged.
2. **Compute → Instances → Create instance**
   - Image: **Canonical Ubuntu 24.04**
   - Shape: **Ampere → VM.Standard.A1.Flex**, 2 OCPUs and 12 GB memory (inside the free allowance)
   - Networking: keep the default VCN and public subnet, and make sure **Assign a public IPv4 address** is on
   - SSH keys: upload your public key, or download the generated private key
   - If you get "Out of capacity", pick another availability domain or try again later.
3. **Open ports 80 and 443 in the cloud firewall.** Open the instance's subnet → its
   **Security List** → **Add Ingress Rules**:
   - Source CIDR `0.0.0.0/0`, IP protocol TCP, destination port `80`
   - Source CIDR `0.0.0.0/0`, IP protocol TCP, destination port `443`

   (The setup script opens the same ports in the VM's own firewall; both are needed.)

## 2. Install and start (about 10 minutes, on the VM)

```bash
ssh ubuntu@<public-ip>
git clone https://github.com/jindalyash07/streamforge.git
bash streamforge/eventflow/deploy/setup-vm.sh
```

The script installs Docker, writes `eventflow/.env.prod` with a random Postgres password and
`SITE_ADDRESS=<ip-with-dashes>.sslip.io`, builds the images and waits until every service is
healthy. It prints the URL when it finishes, for example `https://203-0-113-7.sslip.io`.

[sslip.io](https://sslip.io) maps that name to your IP, which lets Caddy get a real HTTPS
certificate without buying a domain. To use your own domain, point an A record at the VM and set
`SITE_ADDRESS=your.domain` in `.env.prod` before running the script (or re-run it after editing).

## 3. Check it end to end

```bash
bash streamforge/eventflow/deploy/smoke-test.sh https://<ip-with-dashes>.sslip.io
```

It places one order that should be paid and one that should be declined, waits for each to reach
its final status through Kafka, and prints the analytics totals.

## Day-to-day

All commands run from `streamforge/eventflow` on the VM.

| Task | Command |
| --- | --- |
| See container status | `docker compose -f docker-compose.yml -f docker-compose.prod.yml --env-file .env.prod ps` |
| Follow logs for one service | `... logs -f payment_service` |
| Follow one order across services | `... logs | grep <correlation-id>` |
| Deploy a new version | `git pull && bash deploy/setup-vm.sh` |
| Read the dead-letter queue | `... exec payment_service python -m shared.kafka.dlq_consumer` |
| Replay the dead-letter queue | `... exec payment_service python -m shared.kafka.dlq_replay` |
| Stop everything | `... down` (add `-v` to also delete the database) |

## Notes and limits

- Kafka has no volume: its data survives restarts but not `docker compose down`. Orders, payments
  and analytics live in Postgres, which does have a volume, so nothing user-visible is lost.
- The dashboard is public and anyone can place demo orders. The API is rate limited per visitor
  (120 requests/minute per path).
- Prometheus runs on the internal network only, so it is not reachable from the internet. Query
  it from the VM, for example:
  `... exec prometheus wget -qO- 'localhost:9090/api/v1/query?query=eventflow_events_processed_total'`
