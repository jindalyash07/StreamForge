# StreamForge

**An event-driven e-commerce backend built on FastAPI, Apache Kafka and PostgreSQL.**

StreamForge contains **EventFlow**, a set of four independent Python microservices that talk to each other only through Kafka topics. It is built to show the patterns that make event-driven systems reliable in practice: a transactional outbox, consumer groups, manual offset commits, idempotent consumers, retries with exponential backoff, a dead-letter queue, and observability through structured logs and Prometheus metrics.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-ready-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-manifests-326CE5?logo=kubernetes&logoColor=white)
![React](https://img.shields.io/badge/React-dashboard-61DAFB?logo=react&logoColor=black)

**Live demo:** _add your URL here after deploying_ · [Deployment guide](eventflow/deploy/README.md)

---

## Contents

- [How it works](#how-it-works)
- [Services](#services)
- [Reliability patterns](#reliability-patterns)
- [Tech stack](#tech-stack)
- [Getting started](#getting-started)
- [API](#api)
- [Event contract](#event-contract)
- [Observability](#observability)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [Deploying to a server](#deploying-to-a-server)
- [Deploying to Kubernetes](#deploying-to-kubernetes)
- [Project structure](#project-structure)
- [Known limitations and roadmap](#known-limitations-and-roadmap)

---

## How it works

A customer places an order over REST. From there, every step is triggered by an event rather than a direct service call, so each service can be deployed, scaled and replayed on its own.

```mermaid
flowchart LR
    C((Customer)) -->|POST /orders| O[Order Service]
    O -->|order + outbox row,<br/>one transaction| DB[(PostgreSQL)]
    DB -->|outbox relay| T1[[order.created]]
    T1 --> P[Payment Service]
    T1 --> A[Analytics Service]
    P --> T2[[payment.success]]
    P --> T3[[payment.failed]]
    T2 --> N[Notification Service]
    N --> T4[[notification.sent]]
    T2 --> A
    T3 --> A
    T4 --> A
    T2 -->|order status| O
    T3 -->|order status| O
    P -. after 3 failed attempts .-> DLQ[[dead.letter.queue]]
    N -.-> DLQ
    A -.-> DLQ
    DLQ --> D[DLQ debug consumer]
```

```mermaid
sequenceDiagram
    participant Customer
    participant Order as Order Service
    participant Kafka
    participant Payment as Payment Service
    participant Notify as Notification Service
    participant Analytics as Analytics Service

    Customer->>Order: POST /orders
    Order->>Order: commit order + outbox row
    Order-->>Customer: 200 { order_id, status }
    Order->>Kafka: outbox relay publishes order.created
    Kafka->>Payment: order.created
    Kafka->>Analytics: order.created
    Payment->>Kafka: payment.success / payment.failed
    Kafka->>Notify: payment.success
    Notify->>Kafka: notification.sent
    Kafka->>Order: payment.* (order becomes paid or payment_failed)
    Kafka->>Analytics: payment.* and notification.sent
```

## Services

| Service | Port | Consumes | Produces | Owns (PostgreSQL) |
|---|---|---|---|---|
| **Order** | 8000 | REST API, plus `payment.success` and `payment.failed` | `order.created` | `orders` |
| **Payment** | 8001 | `order.created` | `payment.success`, `payment.failed` | `payments` |
| **Notification** | 8002 | `payment.success` | `notification.sent` | `notifications` |
| **Analytics** | 8003 | all four business topics | – | `analytics_snapshots` |

- **Order Service** validates the request and writes the order together with its `order.created` event in one transaction. It also consumes the payment result and moves the order from `created` to `paid` or `payment_failed` (only ever out of `created`, so a late event never overwrites a final state).
- **Payment Service** simulates a payment provider. It records a payment and emits `payment.success` with a provider reference, or `payment.failed` with a reason when the amount is above the per-transaction limit (`PAYMENT_MAX_AMOUNT`, default 100,000) or not positive.
- **Notification Service** records a notification log for each successful payment (simulated e-mail) and emits `notification.sent`.
- **Analytics Service** maintains a single read-model row: total orders, captured revenue (counted on `payment.success`, so declined orders never inflate it), payment success/failure counts, success rate and notifications sent. It serves this at `GET /analytics/summary`.

For convenience all services share one `eventflow` database, but each touches only its own tables. Order, Payment and Notification also write to a shared `outbox_events` table (each relay reads only rows from its own service), which a background **outbox relay** publishes to Kafka, as described below.

Each consumer runs in its own consumer group (`order-service-group`, `payment-service-group`, `notification-service-group`, `analytics-service-group`), so every service receives every message on its topics, while replicas of the same service split partitions between them.

## Reliability patterns

| Pattern | Where | What it guarantees |
|---|---|---|
| **Transactional outbox** | `shared/outbox.py` | Order, Payment and Notification never publish from inside a request or handler. They write the event to `outbox_events` in the same transaction as their business change, so the two commit or roll back together. A relay task publishes pending rows in order, marks them published, and retries from the same row if Kafka is down. Several replicas can relay at once: rows are claimed with `FOR UPDATE SKIP LOCKED`. |
| **Manual offset commits** | `shared/kafka/worker.py` | Auto-commit is off. An offset is committed only after the message was handled or safely parked in the DLQ, so a crash mid-processing means redelivery, not loss. |
| **Idempotent consumers** | `shared/kafka/idempotency.py` | Each handler first inserts `(service, event_id)` into `processed_events`. A unique-constraint violation means "already seen", and the duplicate is skipped. The claim, the business write and the outgoing outbox row share one transaction. Together with the outbox this gives at-least-once delivery with effectively-once processing. |
| **Retry with exponential backoff** | `shared/kafka/retry.py` | Up to 3 attempts per message, waiting 0.5 s then 1 s, each in a fresh database session. |
| **Transient vs permanent failures** | `shared/kafka/errors.py` | A failure that means "a dependency is down" (connection refused or lost, server starting up, deadlock; classified by exception type and PostgreSQL SQLSTATE class) is never dead-lettered: the worker holds the message, retries with capped backoff (1 s → 30 s) and does not commit its offset until the outage ends. Only failures caused by the message itself go to the DLQ. Under a 10-second PostgreSQL stop this took lost orders from 7 per run to 0 (see Benchmarks). |
| **Dead-letter queue** | `shared/kafka/dlq.py` | After the final failed attempt, the original event, the error, the topic and the attempt count go to `dead.letter.queue`, and the consumer moves on instead of blocking the partition. Malformed messages that can never succeed (bad JSON, invalid envelope) skip the retries and go straight to the DLQ. Once the cause is fixed, `python -m shared.kafka.dlq_replay` republishes them; idempotency makes replay safe even for events that half-succeeded. |
| **Idempotent producer** | `shared/kafka/client.py` | `enable_idempotence=True` and `acks="all"` avoid duplicate writes on producer retries. |
| **Correlation IDs** | `shared/logging/middleware.py` | An `X-Correlation-ID` from the HTTP request travels inside every downstream event, so one order can be followed across all services in the logs. |
| **Rate limiting** | `shared/rate_limiting.py` | Fixed-window limit per client, per path, per service, backed by Redis (120 requests/minute by default). It fails open if Redis is unreachable. |
| **Row locks on shared state** | `analytics_service/service.py`, `order_service/repository.py` | The analytics totals row and an order being updated are read `FOR UPDATE`, so concurrent replicas queue instead of overwriting each other. Against real PostgreSQL, 8 concurrent workers counted 74 of 200 orders without the lock and 200 of 200 with it. |
| **Supervised background tasks** | `shared/supervision.py` | If a service's Kafka consumer or outbox relay crashes, `/health` turns `503` and the process exits so Docker or Kubernetes restarts it, instead of serving HTTP while silently processing nothing. |

## Tech stack

- **API:** FastAPI, Uvicorn, Pydantic v2
- **Messaging:** Apache Kafka 3.9 in KRaft mode, no ZooKeeper (via `aiokafka`)
- **Storage:** PostgreSQL 16 with async SQLAlchemy 2.0 and `asyncpg`
- **Cache / rate limiting:** Redis 7
- **Observability:** `prometheus-client`, Prometheus, JSON logging (`python-json-logger`)
- **Dashboard:** React 19 + TypeScript (Vite), served by Caddy with automatic HTTPS
- **Packaging:** Docker, Docker Compose, Kubernetes manifests
- **Testing:** pytest, pytest-asyncio, aiosqlite

## Getting started

### Prerequisites

- Docker and Docker Compose

### Run the whole stack

```bash
git clone https://github.com/jindalyash07/streamforge.git
cd streamforge/eventflow
cp .env.example .env          # optional; the defaults work with Compose
docker compose up --build
```

This starts Kafka (single-node KRaft), PostgreSQL, Redis, Prometheus and the four services. Health checks gate the start-up order: a one-off `kafka-init` container creates the five topics with 3 partitions each (topic auto-creation is disabled on the broker) once Kafka is healthy, and the services start only after that and after Postgres and Redis are healthy. Every long-running container restarts automatically if it exits.

To run the dashboard against this stack: `cd dashboard && npm install && npm run dev`, then open http://localhost:5173.

| Endpoint | URL |
|---|---|
| Order API | http://localhost:8000 |
| Interactive API docs | http://localhost:8000/docs |
| Payment / Notification / Analytics | http://localhost:8001, :8002, :8003 |
| Analytics summary | http://localhost:8003/analytics/summary |
| Prometheus | http://localhost:9090 |

### Place an order

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -H "X-Correlation-ID: demo-123" \
  -d '{"customer_name": "Yash", "product_name": "Laptop", "amount": 50000}'
```

```json
{ "order_id": "…", "status": "created" }
```

Then follow the order through the logs with `docker compose logs -f payment_service notification_service analytics_service`, check that its status moved to `paid` with `curl http://localhost:8000/orders/<order_id>`, and check the totals:

```bash
curl http://localhost:8003/analytics/summary
```

To see a declined payment, place an order above the limit, for example `"amount": 250000`. It produces `payment.failed`, increments `payment_failed_count`, and adds nothing to `total_revenue`.

### Inspect the dead-letter queue

```bash
docker compose exec payment_service python -m shared.kafka.dlq_consumer
```

Replay dead-lettered events once their cause is fixed (`--dry-run` lists them first, `--service payment-service` limits the replay):

```bash
docker compose exec payment_service python -m shared.kafka.dlq_replay --dry-run
docker compose exec payment_service python -m shared.kafka.dlq_replay
```

### Configuration

All services read the same settings from environment variables or `.env` (see `shared/config.py`).

| Variable | Default | Purpose |
|---|---|---|
| `SERVICE_NAME` | `eventflow` | Name used in logs, metrics and the idempotency table |
| `ENVIRONMENT` | `development` | Deployment environment label |
| `LOG_LEVEL` | `INFO` | Log verbosity |
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@postgres:5432/eventflow` | Async SQLAlchemy URL |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka brokers |
| `REDIS_URL` | `redis://redis:6379/0` | Rate-limiter backend |
| `RATE_LIMIT_PER_MINUTE` | `120` | Requests allowed per window |
| `RATE_LIMIT_WINDOW_SECONDS` | `60` | Window length |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1.0` | How often the relay checks for pending events (it is also woken right after each commit) |
| `PAYMENT_MAX_AMOUNT` | `100000` | Simulated provider's per-transaction limit; larger payments are declined |
| `RUN_CONSUMERS` | `true` | Start the Kafka consumer loop with the app (tests turn it off) |

### Troubleshooting

If `docker compose up --build` fails while pulling images with errors like `failed to fetch oauth token` or `http: server gave HTTP response to HTTPS client`, the cause is usually Docker Desktop's proxy settings rather than this project. Check them with:

```powershell
docker info --format "HTTPProxy={{.HTTPProxy}} HTTPSProxy={{.HTTPSProxy}} NoProxy={{.NoProxy}}"
```

If Docker is routed through a proxy such as `http.docker.internal:3128`, disable it in Docker Desktop or set the correct proxy for your network, then retry.

## API

Every service exposes `GET /health` (checks the database connection and that the consumer and relay tasks are running; `503` otherwise) and `GET /metrics` (Prometheus format). In addition:

| Service | Method | Path | Description |
|---|---|---|---|
| Order | `POST` | `/orders` | Create an order and emit `order.created`. Body: `customer_name`, `product_name` (1–255 chars) and `amount` (> 0). Returns `order_id` and `status`. |
| Order | `GET` | `/orders?limit=20` | The most recent orders, newest first (`limit` 1–50). |
| Order | `GET` | `/orders/{order_id}` | Fetch an order, or `404` if it does not exist. Its `status` is `created`, then `paid` or `payment_failed`. |
| Analytics | `GET` | `/analytics/summary` | Totals: orders, captured revenue, payment success/failure counts and rate, notifications sent. |

Optional headers `X-Request-ID` and `X-Correlation-ID` are picked up by the logging middleware and generated when missing.

## Event contract

Every message on every topic uses the same envelope (`shared/schemas/events.py`):

```json
{
  "event_id": "uuid",
  "event_type": "order.created",
  "source": "order-service",
  "timestamp": "2026-11-17T10:00:00Z",
  "correlation_id": "demo-123",
  "trace_id": null,
  "attempt": 0,
  "payload": { "order_id": "…", "customer_name": "Yash", "product_name": "Laptop", "amount": "50000" }
}
```

| Topic | Payload fields |
|---|---|
| `order.created` | `order_id`, `customer_name`, `product_name`, `amount` |
| `payment.success` | `order_id`, `payment_id`, `amount`, `provider_reference` |
| `payment.failed` | `order_id`, `reason` |
| `notification.sent` | `order_id`, `notification_id`, `channel` (`email`) |
| `dead.letter.queue` | `service_name`, `original_topic`, `event`, `error`, `attempts` |

## Observability

- **Structured JSON logs** with timestamp, level, request ID and correlation ID, plus `service`, `topic`, `event_id` and `order_id` when present.
- **Prometheus metrics** on every service, scraped every 15 s through `monitoring/prometheus.yml`:

| Metric | Type | Labels |
|---|---|---|
| `eventflow_http_requests_total` | Counter | service, route, method, status |
| `eventflow_events_processed_total` | Counter | service, topic |
| `eventflow_event_retries_total` | Counter | service, topic |
| `eventflow_event_dlq_total` | Counter | service, topic |
| `eventflow_event_processing_seconds` | Histogram | service, topic |
| `eventflow_service_health` | Gauge | service (1 = healthy) |
| `eventflow_outbox_published_total` | Counter | service, topic |
| `eventflow_outbox_publish_failures_total` | Counter | service, topic |

## Testing

Tests run against SQLite (`aiosqlite`) with a fake Kafka producer, so no broker or database is needed.

```bash
cd eventflow
pip install -r requirements.txt
pytest                       # or: pytest --cov
```

- `tests/unit/test_retry_and_dlq.py`: retries with backoff, idempotent claims, DLQ payloads, failing and malformed messages routed to the DLQ, and every service app importing cleanly.
- `tests/unit/test_outbox.py`: an order and its event commit or roll back together, the relay publishes each row once and in order, it recovers after a broker outage, and it only relays its own service's events.
- `tests/unit/test_order_status.py`: payment results move an order to `paid` or `payment_failed`, duplicates are ignored, a final status is never overwritten, an unknown order goes to the DLQ path, and the recent-orders endpoint.
- `tests/unit/test_supervision.py`: a crashed background task triggers a restart, a cancelled one does not.
- `tests/unit/test_transient_failures.py`: outage errors are classified as transient and held, message errors still reach the DLQ, and the DLQ replay command's selection and offset handling.
- `tests/integration/test_eventflow_flow.py`: the HTTP order flow, the full payment → notification → analytics chain, declined payments, the decline rule's boundaries, duplicate deliveries, and the analytics summary endpoint.

50 tests run in about 3 seconds. SQLite ignores `FOR UPDATE` and `SKIP LOCKED`, so the row-lock behaviour was additionally checked against PostgreSQL 16 (see Reliability patterns).

## Benchmarks

[`eventflow/bench/`](eventflow/bench/README.md) contains a load test and four fault-injection scenarios that run against the Docker stack and verify every order afterwards: none lost, none charged twice, analytics totals exact.

```bash
python -m bench.loadtest --orders 1000 --concurrency 1,8,32
python -m bench.chaos --scenario all   # duplicate replay, service crash, Kafka pause, PostgreSQL stop
```

From the [validation run](eventflow/bench/RESULTS.md) (real PostgreSQL, Kafka replaced by an in-process bus):

| Fault | Result |
| --- | --- |
| All 836 outbox events of 300 settled orders republished | 1,672 duplicate deliveries skipped; 0 extra payments or notifications |
| Payment Service killed mid-load | 0 lost, 0 double charges; settled 5.5 s after restart |
| Broker paused 10 s mid-load | API kept accepting 100% of orders; 0 lost |
| PostgreSQL stopped 10 s under load | 0 lost orders (previous worker: 7 per run) |

## Deploying to a server

The whole stack runs on one small VM with Docker Compose; `docker-compose.prod.yml` closes every port except Caddy's 80/443, sets a real database password, and adds the dashboard with automatic HTTPS. [`deploy/README.md`](eventflow/deploy/README.md) walks through an Oracle Cloud Always Free VM end to end:

```bash
git clone https://github.com/jindalyash07/streamforge.git
bash streamforge/eventflow/deploy/setup-vm.sh            # installs Docker, writes .env.prod, starts everything
bash streamforge/eventflow/deploy/smoke-test.sh https://<ip-with-dashes>.sslip.io
```

## Deploying to Kubernetes

`kubernetes/` contains a namespace plus a Deployment and Service for each microservice (two replicas each), reading `DATABASE_URL` from an `eventflow-secrets` secret.

```bash
kubectl apply -f kubernetes/namespace.yaml
kubectl -n eventflow create secret generic eventflow-secrets \
  --from-literal=database-url='postgresql+asyncpg://user:pass@host:5432/eventflow'
kubectl apply -f kubernetes/
```

The manifests expect Kafka reachable at `kafka:9092` and images tagged `eventflow/<service>:latest`. Kafka, PostgreSQL and Redis themselves are not included.

## Project structure

```
eventflow/
├── order_service/          # REST API + payment.* consumer that sets the order status
├── payment_service/        # order.created  -> payment.success | payment.failed
├── notification_service/   # payment.success -> notification.sent
├── analytics_service/      # all events -> analytics_snapshots read model
├── shared/
│   ├── kafka/              # producer client, worker loop, retry, idempotency, DLQ, topics
│   ├── outbox.py           # transactional outbox: enqueue() and the relay
│   ├── database/           # SQLAlchemy base, async session, models
│   ├── schemas/            # event envelope and payload models
│   ├── logging/            # JSON logging and request-context middleware
│   ├── observability/      # Prometheus metrics
│   ├── rate_limiting.py    # Redis-backed rate-limit middleware
│   ├── supervision.py      # restart the process if a background task crashes
│   └── config.py           # pydantic-settings configuration
├── dashboard/              # React + TypeScript dashboard, Caddyfile, Dockerfile
├── deploy/                 # VM setup script, smoke test, deployment guide
├── tests/                  # unit and integration tests
├── kubernetes/             # namespace, deployments and services
├── monitoring/             # Prometheus scrape config
├── architecture/           # architecture notes
├── Dockerfile.*            # one image per service (python:3.12-slim)
├── docker-compose.yml      # full local stack
└── docker-compose.prod.yml # production overrides (HTTPS, closed ports, real password)
```

## Known limitations and roadmap

**Current limitations**

- Payments are simulated: a fixed per-transaction limit decides success or failure.
- Tables are created with `create_all` at startup. There are no migrations, so adding a column to an existing database needs a manual `ALTER TABLE` (or a fresh volume).
- Published outbox rows are kept forever; a periodic cleanup job is not included yet.
- The single-VM deployment runs one Kafka broker with no volume: topic data survives restarts but not `docker compose down` (orders and totals live in PostgreSQL, which is persisted).
- Kafka, PostgreSQL and Redis are not part of the Kubernetes manifests.

**Planned**

- Use `order_id` as the Kafka message key, so all of one order's events stay in one partition, in order
- Alembic migrations and outbox cleanup
- Grafana dashboards and Prometheus/Grafana Kubernetes manifests
- Kubernetes HPA and Ingress
- Distributed tracing with OpenTelemetry (the envelope already carries `trace_id`)
- Schema registry and event versioning
