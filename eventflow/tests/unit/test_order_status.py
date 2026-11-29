from __future__ import annotations

from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from order_service.app import create_app as create_order_app
from order_service.repository import OrderRepository
from order_service.schemas import CreateOrderRequest
from order_service.service import OrderNotFoundError, OrderService
from shared.database.models import Order
from shared.kafka.topics import PAYMENT_FAILED_TOPIC, PAYMENT_SUCCESS_TOPIC
from shared.schemas.events import EventEnvelope, PaymentFailedPayload, PaymentSuccessPayload


async def _create_order(session_factory, amount: str = "500") -> str:
    service = OrderService(OrderRepository())
    async with session_factory() as session:
        response = await service.create_order(
            session, CreateOrderRequest(customer_name="Yash", product_name="Laptop", amount=Decimal(amount))
        )
        await session.commit()
    return response.order_id


def _success(order_id: str) -> EventEnvelope:
    return EventEnvelope(
        event_type=PAYMENT_SUCCESS_TOPIC,
        source="payment-service",
        payload=PaymentSuccessPayload(
            order_id=order_id, payment_id="p-1", amount=Decimal("500"), provider_reference="pay_123"
        ).model_dump(mode="json"),
    )


def _failed(order_id: str) -> EventEnvelope:
    return EventEnvelope(
        event_type=PAYMENT_FAILED_TOPIC,
        source="payment-service",
        payload=PaymentFailedPayload(order_id=order_id, reason="limit").model_dump(mode="json"),
    )


async def _handle(session_factory, fake_producer, event: EventEnvelope) -> None:
    service = OrderService(OrderRepository())
    async with session_factory() as session:
        await service.handle_payment_result(event, session, fake_producer)
        await session.commit()


async def _status(session_factory, order_id: str) -> str:
    async with session_factory() as session:
        return (await session.get(Order, order_id)).status


@pytest.mark.asyncio
async def test_payment_success_marks_order_paid(session_factory, fake_producer) -> None:
    order_id = await _create_order(session_factory)
    await _handle(session_factory, fake_producer, _success(order_id))
    assert await _status(session_factory, order_id) == "paid"


@pytest.mark.asyncio
async def test_payment_failure_marks_order_failed(session_factory, fake_producer) -> None:
    order_id = await _create_order(session_factory)
    await _handle(session_factory, fake_producer, _failed(order_id))
    assert await _status(session_factory, order_id) == "payment_failed"


@pytest.mark.asyncio
async def test_final_status_is_never_overwritten(session_factory, fake_producer) -> None:
    order_id = await _create_order(session_factory)
    await _handle(session_factory, fake_producer, _success(order_id))
    # A different, late event must not move a paid order to failed.
    await _handle(session_factory, fake_producer, _failed(order_id))
    assert await _status(session_factory, order_id) == "paid"


@pytest.mark.asyncio
async def test_duplicate_payment_event_is_ignored(session_factory, fake_producer) -> None:
    order_id = await _create_order(session_factory)
    event = _success(order_id)
    await _handle(session_factory, fake_producer, event)
    await _handle(session_factory, fake_producer, event)
    assert await _status(session_factory, order_id) == "paid"


@pytest.mark.asyncio
async def test_unknown_order_raises_so_the_event_reaches_the_dlq(session_factory, fake_producer) -> None:
    with pytest.raises(OrderNotFoundError):
        await _handle(session_factory, fake_producer, _success("00000000-0000-0000-0000-000000000000"))


def test_recent_orders_endpoint_lists_newest_first(session_factory, fake_producer, test_settings) -> None:
    app = create_order_app(test_settings, session_factory=session_factory, producer=fake_producer)
    with TestClient(app) as client:
        first = client.post("/orders", json={"customer_name": "A", "product_name": "Pen", "amount": 10}).json()
        second = client.post("/orders", json={"customer_name": "B", "product_name": "Ink", "amount": 20}).json()
        listed = client.get("/orders", params={"limit": 5}).json()
        assert [row["order_id"] for row in listed] == [second["order_id"], first["order_id"]]
        assert listed[0]["status"] == "created" and listed[0]["created_at"]
        assert client.get("/orders", params={"limit": 500}).status_code == 422
        assert client.get("/health").json()["status"] == "ok"
