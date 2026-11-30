"""Throughput and latency of the whole pipeline.

    python -m bench.loadtest --orders 2000 --concurrency 1,8,32

For each concurrency level it places N orders as fast as the API accepts them, waits until
every order has been paid or declined (and notified), then reports:

- API: accepted orders per second and accept latency (p50/p95/p99), measured by the client
- Pipeline: time from an order being accepted to its payment decision and to its
  notification (p50/p95/p99), from database timestamps, and settled orders per second
- Correctness: lost orders, double charges, duplicate notifications, wrong decisions, and
  whether the analytics totals match the database exactly
"""

from __future__ import annotations

import argparse
import asyncio
import time

import httpx

from bench.common import (
    add_target_arguments,
    analytics_summary,
    check_invariants,
    environment,
    pipeline_latencies,
    plan_orders,
    save,
    submit_orders,
    summarize_ms,
    target_from_args,
    wait_for_analytics,
    wait_until_settled,
    as_dict,
)


async def run_level(target, *, orders: int, concurrency: int, decline_share: float, seed: int, timeout_s: float) -> dict:
    plan = plan_orders(orders, decline_share, seed)
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(timeout=30, limits=limits) as client:
        before = await analytics_summary(client, target)
        started = time.perf_counter()
        submissions = await submit_orders(client, target, plan, concurrency=concurrency)
        submit_seconds = time.perf_counter() - started
        accepted = [s for s in submissions if s.ok]
        rows, settled_at = await wait_until_settled(target.database_url, plan.run_tag, len(accepted), timeout_s)
        after = await wait_for_analytics(client, target, before, rows) if before else None

    invariants = check_invariants(rows, {s.order_id for s in accepted}, before, after)
    return {
        "concurrency": concurrency,
        "orders": orders,
        "accepted": len(accepted),
        "rejected": len(submissions) - len(accepted),
        "api": {
            "accepted_per_second": round(len(accepted) / submit_seconds, 1),
            **summarize_ms([s.latency_s for s in accepted]),
        },
        "pipeline": pipeline_latencies(rows),
        "settled_within_s": None if settled_at is None else round(settled_at - started, 2),
        "invariants": {**as_dict(invariants), "passed": invariants.passed},
        "run_tag": plan.run_tag,
    }


def print_table(levels: list[dict]) -> None:
    print()
    print("| Concurrency | Accepted/s | API p50 | API p99 | Order→payment p50 | p99 | Pipeline orders/s | Correct |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for r in levels:
        api, pay = r["api"], r["pipeline"]["order_to_payment"]
        print(
            f"| {r['concurrency']} | {api['accepted_per_second']} | {api['p50_ms']} ms | {api['p99_ms']} ms "
            f"| {pay['p50_ms']} ms | {pay['p99_ms']} ms | {r['pipeline'].get('pipeline_orders_per_second')} "
            f"| {'yes' if r['invariants']['passed'] else 'NO'} |"
        )


async def main_async(args) -> dict:
    target = target_from_args(args)
    levels = []
    for i, concurrency in enumerate(int(c) for c in args.concurrency.split(",")):
        print(f"Concurrency {concurrency}: placing {args.orders} orders...", flush=True)
        level = await run_level(
            target,
            orders=args.orders,
            concurrency=concurrency,
            decline_share=args.decline_share,
            seed=args.seed + i,
            timeout_s=args.timeout,
        )
        inv = level["invariants"]
        print(
            f"  {level['accepted']} accepted at {level['api']['accepted_per_second']}/s; settled in "
            f"{level['settled_within_s']} s; lost {inv['unsettled_orders']}, double charges "
            f"{inv['duplicate_payments']}, analytics {'exact' if not inv['analytics_errors'] else inv['analytics_errors']}"
        )
        levels.append(level)
    print_table(levels)
    result = {"benchmark": "loadtest", "environment": environment(), "levels": levels}
    print(f"\nSaved {save(args.out, 'loadtest', result)}")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Throughput and latency of the StreamForge pipeline")
    parser.add_argument("--orders", type=int, default=1000, help="Orders per concurrency level")
    parser.add_argument("--concurrency", default="1,8,32", help="Comma-separated concurrency levels")
    parser.add_argument("--decline-share", type=float, default=0.2, help="Share of orders above the payment limit")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--timeout", type=float, default=300, help="Seconds to wait for the pipeline to settle")
    add_target_arguments(parser)
    result = asyncio.run(main_async(parser.parse_args()))
    raise SystemExit(0 if all(level["invariants"]["passed"] for level in result["levels"]) else 1)


if __name__ == "__main__":
    main()
