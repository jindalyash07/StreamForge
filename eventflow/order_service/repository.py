from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shared.database.models import Order
from order_service.schemas import CreateOrderRequest


class OrderRepository:
    async def create(self, session: AsyncSession, request: CreateOrderRequest) -> Order:
        order = Order(
            customer_name=request.customer_name,
            product_name=request.product_name,
            amount=request.amount,
            status="created",
        )
        session.add(order)
        await session.flush()
        return order

    async def get(self, session: AsyncSession, order_id: str) -> Order | None:
        return await session.get(Order, order_id)

    async def get_for_update(self, session: AsyncSession, order_id: str) -> Order | None:
        """Load an order and lock its row until the transaction ends (PostgreSQL)."""
        result = await session.execute(select(Order).where(Order.id == order_id).with_for_update())
        return result.scalar_one_or_none()

    async def recent(self, session: AsyncSession, limit: int) -> list[Order]:
        result = await session.execute(select(Order).order_by(Order.created_at.desc()).limit(limit))
        return list(result.scalars().all())
