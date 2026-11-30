"""Republish dead-lettered events to their original topics, once the cause is fixed.

    python -m shared.kafka.dlq_replay                      # replay everything currently in the DLQ
    python -m shared.kafka.dlq_replay --service payment-service
    python -m shared.kafka.dlq_replay --dry-run            # list what would be replayed

Replaying is safe because every consumer is idempotent: if an event already succeeded in one
service (say Analytics) and failed in another (Payment), the replay is skipped by the first
and processed by the second, through the ``processed_events`` table.

The command replays only what is in the DLQ when it starts, so an event that fails again and
lands back in the DLQ is not picked up in a loop. Progress is committed under the
``dlq-replayer`` consumer group, so a second run continues where the first stopped.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition
from pydantic import ValidationError

from shared.config import get_settings
from shared.kafka.client import KafkaProducerClient
from shared.kafka.topics import DEAD_LETTER_QUEUE_TOPIC
from shared.schemas.events import EventEnvelope


logger = logging.getLogger(__name__)


@dataclass
class ReplayReport:
    replayed: int = 0
    skipped_other_service: int = 0
    skipped_malformed: int = 0
    by_topic: dict[str, int] = field(default_factory=dict)


def replay_target(record: Any, service: str | None = None) -> tuple[str, dict] | None | str:
    """Where a DLQ record should be republished.

    Returns ``(topic, event)``, or the reason it is skipped: ``"other-service"`` or ``"malformed"``.
    A malformed envelope failed validation before any retry; replaying it cannot help.
    """
    if not isinstance(record, dict):
        return "malformed"
    if service is not None and record.get("service_name") != service:
        return "other-service"
    topic, event = record.get("original_topic"), record.get("event")
    if not isinstance(topic, str) or not isinstance(event, dict):
        return "malformed"
    try:
        EventEnvelope.model_validate(event)
    except ValidationError:
        return "malformed"
    return topic, event


def _deserialize(value: bytes) -> Any:
    try:
        return json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


async def replay(
    consumer: Any,
    producer: Any,
    *,
    service: str | None = None,
    dry_run: bool = False,
    join_timeout_seconds: float = 30.0,
) -> ReplayReport:
    """Replay the DLQ up to its current end. ``consumer``/``producer`` are started by the caller."""
    report = ReplayReport()
    loop = asyncio.get_running_loop()
    deadline = loop.time() + join_timeout_seconds
    ends: dict[TopicPartition, int] | None = None
    next_offsets: dict[TopicPartition, int] = {}

    while True:
        batch = await consumer.getmany(timeout_ms=1000)
        if ends is None and consumer.assignment():
            ends = await consumer.end_offsets(list(consumer.assignment()))
        for partition, messages in batch.items():
            end = (ends or {}).get(partition)
            for message in messages:
                if end is not None and message.offset >= end:
                    break  # arrived after we started: leave it for the next run
                target = replay_target(message.value, service)
                if target == "other-service":
                    report.skipped_other_service += 1
                elif target == "malformed" or target is None:
                    report.skipped_malformed += 1
                else:
                    topic, event = target
                    if dry_run:
                        logger.info("Would replay %s to %s", event.get("event_id"), topic)
                    else:
                        await producer.send_event(topic, event)
                    report.replayed += 1
                    report.by_topic[topic] = report.by_topic.get(topic, 0) + 1
                next_offsets[partition] = message.offset + 1
        if next_offsets and not dry_run:
            # Explicit offsets: never commit past a message we skipped as "arrived later".
            await consumer.commit(dict(next_offsets))
        if ends is not None:
            done = True
            for partition, end in ends.items():
                if next_offsets.get(partition, await consumer.position(partition)) < end:
                    done = False
            if done:
                return report
        elif loop.time() > deadline:
            raise RuntimeError("Timed out waiting for a DLQ partition assignment")


async def _main(args: argparse.Namespace) -> ReplayReport:
    settings = get_settings()
    consumer = AIOKafkaConsumer(
        DEAD_LETTER_QUEUE_TOPIC,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=args.group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=_deserialize,
    )
    producer = KafkaProducerClient(settings.kafka_bootstrap_servers, client_id="dlq-replayer")
    await consumer.start()
    if not args.dry_run:
        await producer.start()
    try:
        return await replay(consumer, producer, service=args.service, dry_run=args.dry_run)
    finally:
        await consumer.stop()
        await producer.stop()


def main(argv: list[str] | None = None, run: Callable[..., Any] = asyncio.run) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--service", help="Only replay failures recorded by this service (e.g. payment-service)")
    parser.add_argument("--dry-run", action="store_true", help="List what would be replayed; change nothing")
    parser.add_argument("--group", default="dlq-replayer", help="Consumer group that records replay progress")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    report = run(_main(args))
    verb = "Would replay" if args.dry_run else "Replayed"
    print(f"{verb} {report.replayed} event(s) {report.by_topic or ''}".rstrip())
    print(f"Skipped: {report.skipped_other_service} from other services, {report.skipped_malformed} malformed")


if __name__ == "__main__":
    main()
