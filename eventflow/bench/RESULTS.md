# Benchmark results

## Validation run, 30 Nov 2026

**Environment:** cloud workspace, 2 vCPU (Intel Xeon 2.1 GHz), 7 GB RAM; real PostgreSQL 16 and
Redis 7; the four services' real code in one process. **Kafka was replaced by an in-process
message bus** (one queue per consumer group, a message stays queued until its handler finishes,
pausable), because the workspace could not download Kafka. These runs validate the harness and
the fault-handling logic, which runs in the services and PostgreSQL; they say nothing about
Kafka's throughput, so no throughput numbers are reported from them. Run the suite against the
Docker stack for those.

### Fault injection

| Scenario | Fault | Orders | Lost | Double charges | Recovered after fault | Analytics |
| --- | --- | --- | --- | --- | --- | --- |
| Duplicate replay | All 836 outbox events of 300 settled orders republished | 300 | 0 | 0 | — | unchanged |
| Payment Service crash | Consumer killed mid-load for 5 s | 300 | 0 | 0 | 5.5 s | exact |
| Broker pause | Bus frozen mid-load for 10 s | 300 | 0 | 0 | 2.6 s | exact |
| PostgreSQL stop, fixed worker | 10 s, mid-load at 100 orders/s (3 runs) | 1,489 | **0** | 0 | 4.8–5.8 s | exact |
| PostgreSQL stop, previous worker | same (3 runs) | 1,499 | **21** (7 per run) | 0 | never | wrong |

- **Duplicate replay:** the 836 republished events produced 1,672 duplicate deliveries (each
  event goes to every consuming service), and all 1,672 were recognised and skipped:
  0 extra payments, 0 extra notifications, analytics totals unchanged.
- **During the broker pause** the API accepted 200 of 200 orders (p99 13 ms): the transactional
  outbox keeps the write path independent of the broker.
- **During the PostgreSQL stop** the API rejected new orders (it cannot store them) rather than
  acknowledging orders it would lose.
- **The previous worker** retried a failed message 3 times over 1.5 s, then sent it to the
  dead-letter queue and committed the offset. A 10-second database stop therefore stranded
  every message in flight: 7 orders per run were never paid, 13–40 events landed in the DLQ,
  and the analytics totals drifted from the database. The fixed worker classifies the error as
  transient (connection refused, server starting up, connection lost) and holds the message
  with capped backoff instead; it stalled 12 times per run and lost nothing.

## Your runs

Add rows here from `python -m bench.loadtest` and `python -m bench.chaos` against the Docker
stack, with the machine they ran on (the JSON files in `bench/results/` record it).
