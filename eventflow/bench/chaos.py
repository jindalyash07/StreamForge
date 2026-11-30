"""Fault injection: break part of the system while orders are flowing, then prove nothing was
lost or applied twice.

    python -m bench.chaos --scenario all
    python -m bench.chaos --scenario crash-payment --orders 600 --rate 20

Scenarios (fault commands assume the Docker Compose stack; override with --inject/--recover):

  replay-duplicates  After a load settles, mark every one of its outbox rows unpublished, which
                     is exactly the state a relay crash between "send" and "mark sent" leaves.
                     Every event is redelivered; nothing may change.
  crash-payment      SIGKILL the Payment Service mid-load, start it again 5 s later.
  pause-kafka        Freeze the Kafka broker for 30 s mid-load.
  restart-postgres   Stop PostgreSQL mid-load for 10 s, then start it.

Each scenario reports what happened during the fault (how many orders the API still accepted,
latency) and checks the same invariants: every accepted order reaches a final state, nobody is
charged twice, no duplicate notifications, decisions are correct, and the analytics totals
match the database exactly.
"""

from __future__ import annotations

import argparse
import asyncio
import time
from dataclasses import dataclass

import httpx

from bench.common import (
    add_target_arguments,
    analytics_summary,
    as_dict,
    check_invariants,
    connect,
    environment,
    metric_total,
    order_facts,
    plan_orders,
    run_command,
    save,
    submit_orders,
    summarize_ms,
    target_from_args,
    wait_for_analytics,
    wait_until_settled,
)

# How many services consume each topic, so how many duplicate deliveries a replay produces.
CONSUMERS_PER_TOPIC = {"order.created": 2, "payment.success": 3, "payment.failed": 2, "notification.sent": 1}
DUPLICATE_METRIC = "eventflow_duplicate_events_total"
STALL_METRIC = "eventflow_event_stalls_total"


@dataclass(frozen=True)
class Fault:
    name: str
    inject: str  # command, with {compose} standing for the compose prefix
    recover: str
    hold_s: float
    what: str


FAULTS = {
    "crash-payment": Fault(
        "crash-payment", "{compose} kill payment_service", "{compose} start payment_service", 5,
        "Payment Service killed (SIGKILL) mid-load and restarted",
    ),
    "pause-kafka": Fault(
        "pause-kafka", "{compose} pause kafka", "{compose} unpause kafka", 30,
        "Kafka broker frozen mid-load",
    ),
    "restart-postgres": Fault(
        "restart-postgres", "{compose} stop postgres", "{compose} start postgres", 10,
        "PostgreSQL stopped mid-load",
    ),
}
ALL = ["replay-duplicates", "crash-payment", "pause-kafka", "restart-postgres"]


async def run_fault(target, fault: Fault, args) -> dict:
    plan = plan_orders(args.orders, args.decline_share, args.seed)
    inject = (args.inject or fault.inject).format(compose=args.compose)
    recover = (args.recover or fault.recover).format(compose=args.compose)
    hold = args.hold if args.hold is not None else fault.hold_s

    async with httpx.AsyncClient(timeout=10) as client:
        before = await analytics_summary(client, target)
        stalls_before = await metric_total(client, target, STALL_METRIC)
        start = time.perf_counter()
        load = asyncio.create_task(
            submit_orders(client, target, plan, concurrency=args.concurrency, rate_per_second=args.rate)
        )
        await asyncio.sleep(args.fault_at)
        t_inject = time.perf_counter() - start
        print(f"  t={t_inject:5.1f}s  inject:  {inject}", flush=True)
        code, output = await asyncio.to_thread(run_command, inject)
        if code != 0:
            load.cancel()
            raise SystemExit(f"Fault command failed ({code}): {output}")
        await asyncio.sleep(hold)
        t_recover = time.perf_counter() - start
        print(f"  t={t_recover:5.1f}s  recover: {recover}", flush=True)
        code, output = await asyncio.to_thread(run_command, recover)
        if code != 0:
            raise SystemExit(f"Recovery command failed ({code}): {output}")
        submissions = await load
        accepted = [s for s in submissions if s.ok]
        print(f"  load done: {len(accepted)}/{len(submissions)} accepted; waiting for the pipeline...", flush=True)
        rows, settled_at = await wait_until_settled(target.database_url, plan.run_tag, len(accepted), args.timeout)
        after = await wait_for_analytics(client, target, before, rows) if before else None
        stalls_after = await metric_total(client, target, STALL_METRIC)

    during = [s for s in submissions if t_inject <= s.sent_at <= t_recover]
    invariants = check_invariants(rows, {s.order_id for s in accepted}, before, after)
    return {
        "scenario": fault.name,
        "what": fault.what,
        "fault_seconds": round(t_recover - t_inject, 1),
        "orders_sent": len(submissions),
        "orders_accepted": len(accepted),
        "during_fault": {
            "orders_sent": len(during),
            "orders_accepted": sum(1 for s in during if s.ok),
            "api_availability_pct": round(100 * sum(1 for s in during if s.ok) / len(during), 1) if during else None,
            **summarize_ms([s.latency_s for s in during if s.ok]),
        },
        "recovered_all_within_s": None if settled_at is None else round(settled_at - start - t_recover, 1),
        "worker_stalls": None if stalls_before is None or stalls_after is None else int(stalls_after - stalls_before),
        "invariants": {**as_dict(invariants), "passed": invariants.passed},
        "run_tag": plan.run_tag,
    }


async def run_replay(target, args) -> dict:
    plan = plan_orders(args.orders, args.decline_share, args.seed)
    async with httpx.AsyncClient(timeout=10) as client:
        before = await analytics_summary(client, target)
        submissions = await submit_orders(client, target, plan, concurrency=args.concurrency)
        accepted = [s for s in submissions if s.ok]
        rows, settled_at = await wait_until_settled(target.database_url, plan.run_tag, len(accepted), args.timeout)
        if settled_at is None:
            raise SystemExit("The load did not settle; fix that before testing duplicates")
        settled = await wait_for_analytics(client, target, before, rows)
        dup_before = await metric_total(client, target, DUPLICATE_METRIC)

        # The state a relay crash between "sent to Kafka" and "marked sent" leaves behind.
        conn = await connect(target.database_url)
        try:
            reset = await conn.fetch(
                "UPDATE outbox_events SET published_at = NULL "
                "WHERE payload->'payload'->>'order_id' = ANY($1::text[]) RETURNING topic",
                [r["order_id"] for r in rows],
            )
        finally:
            await conn.close()
        expected_duplicates = sum(CONSUMERS_PER_TOPIC.get(r["topic"], 0) for r in reset)
        print(f"  reset {len(reset)} outbox rows; expecting {expected_duplicates} duplicate deliveries", flush=True)

        # Wait until every consumer has seen and skipped its duplicates.
        seen = None
        deadline = time.perf_counter() + args.timeout
        while time.perf_counter() < deadline:
            now = await metric_total(client, target, DUPLICATE_METRIC)
            if dup_before is not None and now is not None:
                seen = int(now - dup_before)
                if seen >= expected_duplicates:
                    break
            elif time.perf_counter() > deadline - args.timeout + 20:
                break  # metrics unavailable: fall back to a fixed wait
            await asyncio.sleep(0.5)
        await asyncio.sleep(2)  # anything a duplicate would wrongly change would show by now

        conn = await connect(target.database_url)
        try:
            rows_after = await order_facts(conn, plan.run_tag)
        finally:
            await conn.close()
        after = await analytics_summary(client, target)

    keys = ["total_orders", "total_revenue", "payment_success_count", "payment_failed_count", "notification_sent_count"]
    changed = [k for k in keys if settled and after and settled[k] != after[k]]
    invariants = check_invariants(rows_after, {s.order_id for s in accepted}, before, after)
    return {
        "scenario": "replay-duplicates",
        "what": "Every outbox event of a settled load republished (relay crash between send and mark)",
        "orders": len(rows),
        "events_republished": len(reset),
        "duplicate_deliveries_expected": expected_duplicates,
        "duplicate_deliveries_skipped": seen,
        "extra_payments": sum(r["payments"] for r in rows_after) - sum(r["payments"] for r in rows),
        "extra_notifications": sum(r["notifications"] for r in rows_after)
        - sum(r["notifications"] for r in rows),
        "analytics_fields_changed": changed,
        "invariants": {**as_dict(invariants), "passed": invariants.passed and not changed},
        "run_tag": plan.run_tag,
    }


def describe(result: dict) -> str:
    inv = result["invariants"]
    verdict = "PASS" if inv["passed"] else "FAIL"
    if result["scenario"] == "replay-duplicates":
        return (
            f"{verdict}  {result['events_republished']} events republished -> "
            f"{result['duplicate_deliveries_skipped']} duplicate deliveries skipped; "
            f"{result['extra_payments']} extra payments, {result['extra_notifications']} extra notifications, "
            f"analytics changed: {result['analytics_fields_changed'] or 'nothing'}"
        )
    d = result["during_fault"]
    settled = (
        f"all {inv['orders_in_db']} orders settled {result['recovered_all_within_s']} s after recovery"
        if result["recovered_all_within_s"] is not None
        else f"{inv['unsettled_orders']} of {inv['orders_in_db']} orders NEVER settled"
    )
    return (
        f"{verdict}  {result['fault_seconds']} s fault; API accepted {d['orders_accepted']}/{d['orders_sent']} "
        f"orders during it; {settled}; lost {inv['unsettled_orders']}, "
        f"double charges {inv['duplicate_payments']}, analytics "
        f"{'exact' if not inv['analytics_errors'] else inv['analytics_errors']}"
    )


async def main_async(args) -> list[dict]:
    target = target_from_args(args)
    names = ALL if args.scenario == "all" else [args.scenario]
    results = []
    for name in names:
        print(f"\n== {name}", flush=True)
        result = await (run_replay(target, args) if name == "replay-duplicates" else run_fault(target, FAULTS[name], args))
        print("  " + describe(result))
        results.append(result)
        await asyncio.sleep(args.pause_between)
    print(f"\nSaved {save(args.out, 'chaos', {'benchmark': 'chaos', 'environment': environment(), 'results': results})}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Fault-injection benchmarks for StreamForge")
    parser.add_argument("--scenario", choices=ALL + ["all"], default="all")
    parser.add_argument("--orders", type=int, default=600)
    parser.add_argument("--rate", type=float, default=20, help="Orders per second during fault scenarios")
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--decline-share", type=float, default=0.2)
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--fault-at", type=float, default=5, help="Seconds into the load to inject the fault")
    parser.add_argument("--hold", type=float, default=None, help="Fault duration in seconds (default per scenario)")
    parser.add_argument("--compose", default="docker compose", help="Compose command prefix used by fault commands")
    parser.add_argument("--inject", help="Custom fault command (overrides the scenario's)")
    parser.add_argument("--recover", help="Custom recovery command (overrides the scenario's)")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--pause-between", type=float, default=5)
    add_target_arguments(parser)
    results = asyncio.run(main_async(parser.parse_args()))
    raise SystemExit(0 if all(r["invariants"]["passed"] for r in results) else 1)


if __name__ == "__main__":
    main()
