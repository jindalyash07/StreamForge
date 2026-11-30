"""Shared pieces of the benchmark harness: load generation, database checks, statistics.

Every run tags its orders with a unique customer name (``bench-<run id>``), so results are
computed from exactly the orders this run created, read straight from PostgreSQL, even when
the database already holds other data.
"""

from __future__ import annotations

import asyncio
import json
import platform
import random
import re
import shlex
import subprocess
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import asyncpg
import httpx

DECLINE_AMOUNT = Decimal("250000")  # above the simulated provider's 100,000 limit


# --- configuration ------------------------------------------------------------------------


@dataclass
class Target:
    order_url: str = "http://localhost:8000"
    analytics_url: str = "http://localhost:8003"
    database_url: str = "postgresql://postgres:postgres@localhost:5432/eventflow"
    metrics_urls: tuple[str, ...] = (
        "http://localhost:8000/metrics",
        "http://localhost:8001/metrics",
        "http://localhost:8002/metrics",
        "http://localhost:8003/metrics",
    )


def add_target_arguments(parser) -> None:
    defaults = Target()
    parser.add_argument("--order-url", default=defaults.order_url)
    parser.add_argument("--analytics-url", default=defaults.analytics_url)
    parser.add_argument("--database-url", default=defaults.database_url)
    parser.add_argument(
        "--metrics-urls",
        default=",".join(defaults.metrics_urls),
        help="Comma-separated /metrics endpoints of every service (used to count skipped duplicates)",
    )
    parser.add_argument("--out", default="bench/results", help="Directory for JSON results")


def target_from_args(args) -> Target:
    return Target(
        order_url=args.order_url.rstrip("/"),
        analytics_url=args.analytics_url.rstrip("/"),
        database_url=args.database_url,
        metrics_urls=tuple(u.strip() for u in args.metrics_urls.split(",") if u.strip()),
    )


# --- statistics ---------------------------------------------------------------------------


def percentile(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile (p in 0..100). None for an empty list."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, min(len(ordered), round(p / 100 * len(ordered) + 0.5)))
    return ordered[rank - 1]


def summarize_ms(values_seconds: list[float]) -> dict[str, float | None]:
    ms = [v * 1000 for v in values_seconds]
    return {
        "p50_ms": _r(percentile(ms, 50)),
        "p95_ms": _r(percentile(ms, 95)),
        "p99_ms": _r(percentile(ms, 99)),
        "max_ms": _r(max(ms) if ms else None),
    }


def _r(value: float | None) -> float | None:
    return None if value is None else round(value, 1)


# --- load generation ----------------------------------------------------------------------


@dataclass
class Submission:
    index: int
    sent_at: float  # time.perf_counter() when the request was sent
    latency_s: float
    ok: bool
    order_id: str | None = None
    status_code: int | None = None
    error: str | None = None


@dataclass
class OrderPlan:
    run_tag: str
    amounts: list[Decimal]

    @property
    def expected_declines(self) -> int:
        return sum(1 for a in self.amounts if a > Decimal("100000"))


def plan_orders(count: int, decline_share: float, seed: int) -> OrderPlan:
    rng = random.Random(seed)
    amounts = [
        DECLINE_AMOUNT if rng.random() < decline_share else Decimal(rng.randint(100, 50000))
        for _ in range(count)
    ]
    return OrderPlan(run_tag=f"bench-{uuid.uuid4().hex[:10]}", amounts=amounts)


async def submit_orders(
    client: httpx.AsyncClient,
    target: Target,
    plan: OrderPlan,
    *,
    concurrency: int,
    rate_per_second: float | None = None,
) -> list[Submission]:
    """POST every planned order. With ``rate_per_second``, requests start on a fixed schedule
    (an open-loop load, so a slow or failing server doesn't slow the generator down)."""
    results: list[Submission] = []
    semaphore = asyncio.Semaphore(concurrency)
    start = time.perf_counter()

    async def one(index: int, amount: Decimal) -> None:
        if rate_per_second:
            delay = start + index / rate_per_second - time.perf_counter()
            if delay > 0:
                await asyncio.sleep(delay)
        async with semaphore:
            sent = time.perf_counter()
            body = {"customer_name": plan.run_tag, "product_name": f"item-{index}", "amount": str(amount)}
            try:
                response = await client.post(
                    f"{target.order_url}/orders",
                    json=body,
                    headers={"X-Correlation-ID": f"{plan.run_tag}-{index}"},
                )
                ok = response.status_code == 200
                results.append(
                    Submission(
                        index=index,
                        sent_at=sent - start,
                        latency_s=time.perf_counter() - sent,
                        ok=ok,
                        order_id=response.json().get("order_id") if ok else None,
                        status_code=response.status_code,
                        error=None if ok else response.text[:200],
                    )
                )
            except httpx.HTTPError as exc:
                results.append(
                    Submission(index, sent - start, time.perf_counter() - sent, False, error=type(exc).__name__)
                )

    await asyncio.gather(*(one(i, a) for i, a in enumerate(plan.amounts)))
    results.sort(key=lambda s: s.index)
    return results


# --- database checks ----------------------------------------------------------------------


ORDER_FACTS_SQL = """
SELECT o.id::text AS order_id, o.amount, o.status, o.created_at,
       (SELECT count(*) FROM payments p WHERE p.order_id = o.id) AS payments,
       (SELECT min(p.status) FROM payments p WHERE p.order_id = o.id) AS payment_status,
       (SELECT min(p.processed_at) FROM payments p WHERE p.order_id = o.id) AS paid_at,
       (SELECT count(*) FROM notifications n WHERE n.order_id = o.id) AS notifications,
       (SELECT min(n.sent_at) FROM notifications n WHERE n.order_id = o.id) AS notified_at
FROM orders o WHERE o.customer_name = $1
"""


async def connect(database_url: str) -> asyncpg.Connection:
    return await asyncpg.connect(database_url)


async def order_facts(conn: asyncpg.Connection, run_tag: str) -> list[asyncpg.Record]:
    return await conn.fetch(ORDER_FACTS_SQL, run_tag)


def is_settled(row: asyncpg.Record) -> bool:
    """Payment made, order status updated, and (for paid orders) the notification recorded."""
    if row["payments"] < 1 or row["status"] == "created":
        return False
    return row["status"] != "paid" or row["notifications"] >= 1


async def wait_until_settled(
    database_url: str,
    run_tag: str,
    expected_orders: int,
    timeout_s: float,
    *,
    poll_s: float = 0.5,
) -> tuple[list[asyncpg.Record], float | None]:
    """Poll until every order of the run is settled. Retries through a database outage.

    Returns the final rows and the wall-clock time (``time.perf_counter()``) when the run
    settled, or None if it timed out.
    """
    deadline = time.perf_counter() + timeout_s
    rows: list[asyncpg.Record] = []
    while True:
        try:
            conn = await connect(database_url)
            try:
                rows = await order_facts(conn, run_tag)
            finally:
                await conn.close()
            if len(rows) >= expected_orders and all(is_settled(r) for r in rows):
                return rows, time.perf_counter()
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
            pass  # the database is part of the experiment; keep waiting
        if time.perf_counter() > deadline:
            return rows, None
        await asyncio.sleep(poll_s)


@dataclass
class Invariants:
    orders_in_db: int
    accepted_missing_from_db: int
    unsettled_orders: int  # never reached a final state: lost or stranded
    duplicate_payments: int  # orders charged more than once
    duplicate_notifications: int
    status_mismatches: int  # order status disagrees with the payment result
    wrong_decisions: int  # paid when it should be declined, or the reverse
    analytics_errors: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not (
            self.accepted_missing_from_db
            or self.unsettled_orders
            or self.duplicate_payments
            or self.duplicate_notifications
            or self.status_mismatches
            or self.wrong_decisions
            or self.analytics_errors
        )


def check_invariants(
    rows: list[asyncpg.Record],
    accepted_ids: set[str],
    analytics_before: dict | None,
    analytics_after: dict | None,
) -> Invariants:
    by_id = {r["order_id"]: r for r in rows}
    paid = [r for r in rows if r["status"] == "paid"]
    declined = [r for r in rows if r["status"] == "payment_failed"]
    expected_status = {"success": "paid", "failed": "payment_failed"}
    inv = Invariants(
        orders_in_db=len(rows),
        accepted_missing_from_db=len(accepted_ids - by_id.keys()),
        unsettled_orders=sum(1 for r in rows if not is_settled(r)),
        duplicate_payments=sum(1 for r in rows if r["payments"] > 1),
        duplicate_notifications=sum(1 for r in rows if r["notifications"] > 1),
        status_mismatches=sum(
            1 for r in rows if r["payment_status"] and expected_status.get(r["payment_status"]) != r["status"]
        ),
        wrong_decisions=sum(1 for r in paid if r["amount"] > 100000)
        + sum(1 for r in declined if r["amount"] <= 100000),
    )
    if analytics_before is not None and analytics_after is not None:
        expected = {
            "total_orders": len(rows),
            "payment_success_count": len(paid),
            "payment_failed_count": len(declined),
            "notification_sent_count": len(paid),
        }
        for key, want in expected.items():
            got = analytics_after[key] - analytics_before[key]
            if got != want:
                inv.analytics_errors.append(f"{key} moved by {got}, expected {want}")
        revenue = Decimal(analytics_after["total_revenue"]) - Decimal(analytics_before["total_revenue"])
        want_revenue = sum((r["amount"] for r in paid), Decimal("0"))
        if revenue != want_revenue:
            inv.analytics_errors.append(f"total_revenue moved by {revenue}, expected {want_revenue}")
    return inv


async def analytics_summary(client: httpx.AsyncClient, target: Target) -> dict | None:
    try:
        response = await client.get(f"{target.analytics_url}/analytics/summary")
        return response.json() if response.status_code == 200 else None
    except httpx.HTTPError:
        return None


async def wait_for_analytics(
    client: httpx.AsyncClient, target: Target, before: dict, rows: list[asyncpg.Record], timeout_s: float = 30
) -> dict | None:
    """Analytics trails the other services slightly; wait until its totals have caught up."""
    deadline = time.perf_counter() + timeout_s
    latest = None
    while time.perf_counter() < deadline:
        latest = await analytics_summary(client, target)
        if latest is not None and not check_invariants(rows, set(), before, latest).analytics_errors:
            return latest
        await asyncio.sleep(0.5)
    return latest


# --- Prometheus counters ------------------------------------------------------------------

_SAMPLE = re.compile(r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(?P<labels>[^}]*)\})?\s+(?P<value>\S+)$")


async def metric_total(client: httpx.AsyncClient, target: Target, name: str) -> float | None:
    """Sum of one counter across every service's /metrics endpoint (None if none answered)."""
    total, answered = 0.0, False
    for url in target.metrics_urls:
        try:
            response = await client.get(url)
        except httpx.HTTPError:
            continue
        if response.status_code != 200:
            continue
        answered = True
        for line in response.text.splitlines():
            match = _SAMPLE.match(line)
            if match and match["name"] == name:
                total += float(match["value"])
    return total if answered else None


# --- latency from database timestamps -----------------------------------------------------


def pipeline_latencies(rows: list[asyncpg.Record]) -> dict[str, Any]:
    """Order accepted -> payment decided, and -> notification sent, from database timestamps."""
    to_payment = [(r["paid_at"] - r["created_at"]).total_seconds() for r in rows if r["paid_at"]]
    to_notification = [(r["notified_at"] - r["created_at"]).total_seconds() for r in rows if r["notified_at"]]
    out: dict[str, Any] = {
        "order_to_payment": summarize_ms(to_payment),
        "order_to_notification": summarize_ms(to_notification),
    }
    if rows and all(r["paid_at"] for r in rows):
        first = min(r["created_at"] for r in rows)
        last = max(r["paid_at"] for r in rows)
        span = (last - first).total_seconds()
        out["pipeline_orders_per_second"] = round(len(rows) / span, 1) if span > 0 else None
    return out


# --- shell commands and output ------------------------------------------------------------


def run_command(command: str) -> tuple[int, str]:
    """Run a fault-injection command such as ``docker compose kill payment_service``."""
    completed = subprocess.run(shlex.split(command, posix=platform.system() != "Windows"), capture_output=True, text=True)
    return completed.returncode, (completed.stdout + completed.stderr).strip()


def environment() -> dict[str, Any]:
    return {
        "when": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "machine": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": __import__("os").cpu_count(),
    }


def save(out_dir: str, name: str, result: dict) -> Path:
    path = Path(out_dir)
    path.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    file = path / f"{stamp}-{name}.json"
    file.write_text(json.dumps(result, indent=2, default=str))
    return file


def as_dict(obj: Any) -> Any:
    return asdict(obj) if hasattr(obj, "__dataclass_fields__") else obj
