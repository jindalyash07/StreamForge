from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from aiokafka import TopicPartition
from asyncpg.exceptions import (
    CannotConnectNowError,
    ConnectionDoesNotExistError,
    DeadlockDetectedError,
    UniqueViolationError,
)
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

from shared.kafka.dlq_replay import replay, replay_target
from shared.kafka.errors import is_transient
from shared.kafka.topics import DEAD_LETTER_QUEUE_TOPIC
from shared.kafka.worker import KafkaWorker
from shared.schemas.events import EventEnvelope


def _wrapped(orig: Exception, cls=OperationalError, invalidated: bool = False) -> Exception:
    return cls("SELECT 1", {}, orig, connection_invalidated=invalidated)


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(111, "Connection refused"),  # TCP: server down
        FileNotFoundError(2, "No such file"),  # Unix socket: server down
        TimeoutError(),
        CannotConnectNowError("the database system is starting up"),
        ConnectionDoesNotExistError("connection was closed in the middle of operation"),
        DeadlockDetectedError("deadlock detected"),
        _wrapped(ConnectionRefusedError()),
        _wrapped(RuntimeError("socket closed"), cls=DBAPIError, invalidated=True),
    ],
    ids=lambda e: type(e).__name__,
)
def test_dependency_outages_are_transient(error: Exception) -> None:
    assert is_transient(error)


@pytest.mark.parametrize(
    "error",
    [
        ValueError("bad payload"),
        RuntimeError("bug"),
        LookupError("order not found"),
        _wrapped(UniqueViolationError("duplicate key"), cls=IntegrityError),
    ],
    ids=lambda e: type(e).__name__,
)
def test_message_problems_are_permanent(error: Exception) -> None:
    assert not is_transient(error)


def test_transient_cause_is_found_through_exception_chaining() -> None:
    try:
        try:
            raise ConnectionRefusedError(111, "refused")
        except ConnectionRefusedError as inner:
            raise RuntimeError("handler failed") from inner
    except RuntimeError as outer:
        assert is_transient(outer)


def _event_dict(event_id: str = "evt-t") -> dict:
    return {
        "event_id": event_id,
        "event_type": "order.created",
        "source": "order-service",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "payload": {"order_id": "o-1", "customer_name": "Yash", "product_name": "Laptop", "amount": "1.00"},
    }


def _worker(handler, session_factory, producer) -> KafkaWorker:
    return KafkaWorker(
        service_name="payment-service",
        bootstrap_servers="unused:9092",
        topics=["order.created"],
        group_id="payment-service-group",
        handler=handler,
        session_factory=session_factory,
        producer=producer,
        retry_initial_delay=0,
        stall_initial_delay=0,
    )


@pytest.mark.asyncio
async def test_database_outage_holds_the_message_instead_of_dead_lettering(session_factory, fake_producer) -> None:
    calls = {"count": 0}

    async def handler(event: EventEnvelope, session, producer) -> None:
        calls["count"] += 1
        if calls["count"] <= 7:  # more than one full round of retries
            raise _wrapped(ConnectionRefusedError(111, "Connection refused"))

    handled = await _worker(handler, session_factory, fake_producer).process_message("order.created", _event_dict())

    assert handled is True
    assert calls["count"] == 8
    assert fake_producer.sent == []  # nothing went to the DLQ


@pytest.mark.asyncio
async def test_permanent_failure_still_goes_to_the_dlq_after_three_attempts(session_factory, fake_producer) -> None:
    calls = {"count": 0}

    async def handler(event: EventEnvelope, session, producer) -> None:
        calls["count"] += 1
        raise LookupError("order not found")

    handled = await _worker(handler, session_factory, fake_producer).process_message("order.created", _event_dict())

    assert handled is False
    assert calls["count"] == 3
    assert fake_producer.sent[0][0] == DEAD_LETTER_QUEUE_TOPIC


# --- DLQ replay ---------------------------------------------------------------------------


def _dlq_record(service: str = "payment-service", event: dict | None = None) -> dict:
    return {
        "service_name": service,
        "original_topic": "order.created",
        "event": event if event is not None else _event_dict(),
        "error": "boom",
        "attempts": 3,
    }


def test_replay_target_selects_by_service_and_skips_malformed() -> None:
    assert replay_target(_dlq_record())[0] == "order.created"
    assert replay_target(_dlq_record("analytics-service"), service="payment-service") == "other-service"
    assert replay_target(_dlq_record(event={"raw": "not an envelope"})) == "malformed"
    assert replay_target("garbage") == "malformed"


class _FakeConsumer:
    """Just enough of AIOKafkaConsumer for the replay loop: one partition, a fixed log."""

    def __init__(self, records: list[dict], end: int) -> None:
        self.partition = TopicPartition(DEAD_LETTER_QUEUE_TOPIC, 0)
        self.log = [SimpleNamespace(offset=i, value=r) for i, r in enumerate(records)]
        self.end = end
        self.fetched = False
        self.committed: dict | None = None

    def assignment(self):
        return {self.partition}

    async def end_offsets(self, partitions):
        return {self.partition: self.end}

    async def getmany(self, timeout_ms: int):
        if self.fetched:
            return {}
        self.fetched = True
        return {self.partition: self.log}

    async def position(self, partition):
        return len(self.log) if self.fetched else 0

    async def commit(self, offsets):
        self.committed = offsets


@pytest.mark.asyncio
async def test_replay_republishes_up_to_the_starting_end_and_commits_exactly_there(fake_producer) -> None:
    records = [_dlq_record(), _dlq_record("analytics-service"), _dlq_record(event={"raw": "x"}), _dlq_record()]
    # The DLQ ended at offset 3 when the replay started; record 3 arrived afterwards.
    consumer = _FakeConsumer(records, end=3)

    report = await replay(consumer, fake_producer, service="payment-service")

    assert report.replayed == 1
    assert report.skipped_other_service == 1
    assert report.skipped_malformed == 1
    assert [topic for topic, _ in fake_producer.sent] == ["order.created"]
    assert consumer.committed == {consumer.partition: 3}  # record 3 stays for the next run


@pytest.mark.asyncio
async def test_dry_run_publishes_and_commits_nothing(fake_producer) -> None:
    consumer = _FakeConsumer([_dlq_record()], end=1)
    report = await replay(consumer, fake_producer, dry_run=True)
    assert report.replayed == 1
    assert fake_producer.sent == []
    assert consumer.committed is None
