"""Outbox pattern implementation for ERP Simulator."""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.erp_sim.models import OutboxEvent
from shared.events import Event


async def write_outbox_event(db: AsyncSession, event: Event) -> OutboxEvent:
    """Write an event to the outbox table."""
    outbox_event = OutboxEvent(
        event_type=event.event_type.value,
        payload_json=event.model_dump_json(),
    )
    db.add(outbox_event)
    return outbox_event


async def get_unpublished_events(db: AsyncSession, limit: int = 100) -> list[OutboxEvent]:
    """Get unpublished outbox events ordered by creation time."""
    result = await db.execute(
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.created_at)
        .limit(limit)
    )
    return list(result.scalars().all())


async def mark_event_published(db: AsyncSession, event: OutboxEvent) -> None:
    """Mark an outbox event as published."""
    from datetime import datetime
    event.published_at = datetime.utcnow()


async def mark_event_failed(db: AsyncSession, event: OutboxEvent, error: str) -> None:
    """Mark an outbox event as failed and increment retry count."""
    event.retry_count += 1
    event.last_error = error
