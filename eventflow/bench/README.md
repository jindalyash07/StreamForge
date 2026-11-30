# Benchmarks

Two scripts, both run from your machine against the running Docker Compose stack:

- **`bench.loadtest`**: throughput and latency of the whole pipeline, plus a correctness check
  of every order.
- **`bench.chaos`**: breaks part of the system while orders are flowing, then proves nothing
  was lost or applied twice.

Every run tags its orders (`customer_name = bench-<id>`) and computes results from exactly
those orders, read from PostgreSQL. Each run also checks the same invariants, and the script
exits non-zero if any of them fails:

| Invariant | How it is checked |
| --- | --- |
| No lost orders | Every accepted order has a payment and a final status (`paid` / `payment_failed`); paid orders have a notification |
| No double charges | No order has more than one `payments` row |
| No duplicate notifications | No order has more than one `notifications` row |
| Correct decisions | Paid ⇔ amount ≤ 100,000 |
| Order status agrees with payment | `paid` ⇔ payment `success` |
| Analytics exact | `/analytics/summary` moved by exactly this run's orders, payments, notifications and revenue |

## Setup (once)

PowerShell on Windows (use `source .venv-bench/bin/activate` on macOS/Linux):

```powershell
cd streamforge\eventflow
docker compose -f docker-compose.yml -f bench/docker-compose.bench.yml up -d --build
python -m venv .venv-bench
.\.venv-bench\Scripts\Activate.ps1
pip install -r bench/requirements.txt
```

`bench/docker-compose.bench.yml` only lifts the API rate limit: the load generator sends every
request from one IP, which the normal limit (120 requests/minute) would throttle.

Wait until `docker compose ps` shows every service running before you start.

## Load test

```powershell
python -m bench.loadtest --orders 1000 --concurrency 1,8,32
```

Prints a table like:

```
| Concurrency | Accepted/s | API p50 | API p99 | Order→payment p50 | p99 | Pipeline orders/s | Correct |
```

- **Accepted/s, API p50/p99**: how fast `POST /orders` answers, measured by the client. An
  accepted order is already durable (order row + outbox row, one transaction).
- **Order→payment p50/p99**: from the order's `created_at` to the payment's `processed_at`
  (database timestamps), i.e. outbox relay → Kafka → Payment Service. The JSON result also has
  order→notification.
- **Pipeline orders/s**: orders fully decided per second, end to end.

When the API accepts faster than the pipeline drains, order→payment latency grows with the
backlog. That is the expected behaviour of a queue, not a bug: the pipeline orders/s column is
the sustainable rate.

## Chaos tests

```powershell
python -m bench.chaos --scenario all
```

| Scenario | Fault (default) | What it proves |
| --- | --- | --- |
| `replay-duplicates` | Marks every outbox row of a settled load unpublished: the exact state a relay crash between "sent" and "marked sent" leaves | Every event is redelivered to every consumer; nothing changes (counts the skipped duplicates through `eventflow_duplicate_events_total`) |
| `crash-payment` | `docker compose kill payment_service`, `start` 5 s later | An in-flight message whose offset was not committed is redelivered and applied once |
| `pause-kafka` | `docker compose pause kafka` for 30 s | The API keeps accepting orders (the outbox absorbs the outage) and everything is delivered afterwards |
| `restart-postgres` | `docker compose stop postgres` for 10 s | Consumers hold their messages instead of dead-lettering them; nothing is stranded |

Run one at a time with `--scenario crash-payment`. Useful options: `--orders`, `--rate`
(orders/s during the fault), `--fault-at`, `--hold` (fault length), and `--inject` /
`--recover` to supply your own fault commands.

To make `restart-postgres` meaningful, the pipeline must have a backlog when the database
stops, so use a `--rate` above the "Pipeline orders/s" from the load test, for example
`--rate 100 --orders 1000`.

### Reproducing the database-outage bug (before / after)

The fix that makes `restart-postgres` pass lives in `shared/kafka/worker.py`. To measure the
behaviour before it, put back only that file, rebuild, run, then restore it:

```powershell
git checkout f5194f3 -- shared/kafka/worker.py     # the worker before the fix
docker compose -f docker-compose.yml -f bench/docker-compose.bench.yml up -d --build
python -m bench.chaos --scenario restart-postgres --rate 100 --orders 1000 --timeout 60

git checkout HEAD -- shared/kafka/worker.py        # the fixed worker
docker compose -f docker-compose.yml -f bench/docker-compose.bench.yml up -d --build
python -m bench.chaos --scenario restart-postgres --rate 100 --orders 1000
```

## Results

Each run writes a JSON file to `bench/results/` (git-ignored) with the full numbers and the
machine it ran on. [`RESULTS.md`](RESULTS.md) records published runs.
