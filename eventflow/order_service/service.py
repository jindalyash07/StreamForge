from __future__ import annotations

from decimal import Decimal

from sqlalchemy.ext.asyncio import AsyncSession

from shared.database.models import Order
from shared.kafka.client import KafkaProducerClient
from shared.kafka.idempotency import claim_event
from shared.kafka.topics import ORDER_CREATED_TOPIC, PAYMENT_FAILED_TOPIC, PAYMENT_SUCCESS_TOPIC
from shared.logging.middleware import correlation_id_var
from shared.observability.metrics import EVENTS_PROCESSED, PROCESSING_LATENCY
from shared.outbox import enqueue
from shared.schemas.events import EventEnvelope, OrderCreatedPayload, PaymentFailedPayload, PaymentSuccessPayload

from order_service.repository import OrderRepository
from order_service.schemas import CreateOrderRequest, CreateOrderResponse, OrderReadResponse


# An order moves from "created" to exactly one final state, decided by the payment result.
ORDER_CREATED = "created"
ORDER_PAID = "paid"
ORDER_PAYMENT_FAILED = "payment_failed"


class OrderNotFoundError(LookupError):
    """A payment result referenced an order this service has no record of."""


class OrderService:
    def __init__(self, repository: OrderRepository, service_name: str = "order-service") -> None:
        self.repository = repository
        self.service_name = service_name

    async def create_order(self, session, request: CreateOrderRequest) -> CreateOrderResponse:
        """Persist the order and stage ``order.created`` in the outbox.

        Both rows are written with the caller's session, so they commit atomically; the
        caller commits, and the outbox relay publishes the event afterwards.
        """
        order = await self.repository.create(session, request)
        event = EventEnvelope(
            event_type=ORDER_CREATED_TOPIC,
            source=self.service_name,
            correlation_id=correlation_id_var.get(),
            payload=OrderCreatedPayload(
                order_id=order.id,
                customer_name=order.customer_name,
                product_name=order.product_name,
                amount=Decimal(order.amount),
            ).model_dump(mode="json"),
        )
        enqueue(session, ORDER_CREATED_TOPIC, event)
        return CreateOrderResponse(order_id=order.id, status=order.status)

    async def get_order(self, session, order_id: str) -> OrderReadResponse | None:
        order = await self.repository.get(session, order_id)
        if not order:
            return None
        return self._to_response(order)

    async def recent_orders(self, session, limit: int) -> list[OrderReadResponse]:
        return [self._to_response(order) for order in await self.repository.recent(session, limit)]

    async def handle_payment_result(
        self, event: EventEnvelope, session: AsyncSession, producer: KafkaProducerClient
    ) -> None:
        """Move the order to ``paid`` or ``payment_failed`` when the Payment Service reports back."""
        with PROCESSING_LATENCY.labels(self.service_name, event.event_type).time():
            if not await claim_event(session, self.service_name, event.event_id, event.event_type):
                return

            if event.event_type == PAYMENT_SUCCESS_TOPIC:
                order_id = PaymentSuccessPayload.model_validate(event.payload).order_id
                new_status = ORDER_PAID
            elif event.event_type == PAYMENT_FAILED_TOPIC:
                order_id = PaymentFailedPayload.model_validate(event.payload).order_id
                new_status = ORDER_PAYMENT_FAILED
            else:
                raise ValueError(f"unexpected event type {event.event_type!r}")

            order = await self.repository.get_for_update(session, order_id)
            if order is None:
                # Raising sends the event through retries and on to the DLQ, where it can be inspected.
                raise OrderNotFoundError(f"order {order_id} not found")
            # Only a pending order changes state, so a stray late event never overwrites a final one.
            if order.status == ORDER_CREATED:
                order.status = new_status
            await session.flush()
            EVENTS_PROCESSED.labels(self.service_name, event.event_type).inc()

    @staticmethod
    def _to_response(order: Order) -> OrderReadResponse:
        return OrderReadResponse(
            order_id=order.id,
            customer_name=order.customer_name,
            product_name=order.product_name,
            amount=order.amount,
            status=order.status,
            created_at=order.created_at,
        )
