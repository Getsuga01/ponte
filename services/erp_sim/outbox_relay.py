"""Outbox Relay for publishing events to RabbitMQ."""

import logging
from collections.abc import Callable

from aio_pika import ExchangeType, Message, connect_robust
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.erp_sim.models import OutboxEvent
from shared.config import get_erp_config

config = get_erp_config()
logger = logging.getLogger(__name__)

# Type alias for session factory
SessionFactory = Callable[[], AsyncSession]


class OutboxRelay:
    """Relay that polls the outbox table and publishes events to RabbitMQ."""

    def __init__(
        self,
        session_factory: SessionFactory,
        rabbitmq_connection: AbstractConnection | None = None,
        rabbitmq_url: str | None = None,
        batch_size: int = 100,
    ):
        self.session_factory = session_factory
        self.rabbitmq_connection = rabbitmq_connection
        self.rabbitmq_url = rabbitmq_url or config.rabbitmq_url
        self.batch_size = batch_size
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None

    async def _ensure_connection(self) -> AbstractChannel:
        """Ensure RabbitMQ connection and channel are established."""
        if self._channel is None or getattr(self._channel, "is_closed", True):
            # If no connection or connection is closed, create new one
            # (unless a pre-connected mock was provided for testing)
            if self.rabbitmq_connection is None or getattr(self.rabbitmq_connection, "is_closed", True):
                self.rabbitmq_connection = await connect_robust(self.rabbitmq_url)
            self._channel = await self.rabbitmq_connection.channel()
            self._exchange = await self._channel.declare_exchange(
                "erp.events",
                ExchangeType.TOPIC,
                durable=True,
            )
        return self._channel

    async def process_batch(self) -> int:
        """Process a batch of unpublished events."""
        async with self.session_factory() as session:
            events = await self._get_unpublished_events(session)

        if not events:
            return 0

        channel = await self._ensure_connection()
        published_count = 0

        for event in events:
            try:
                await self._publish_event(channel, event)
                async with self.session_factory() as session:
                    await self._mark_published(session, event)
                published_count += 1
                logger.info(f"Published outbox event {event.id} ({event.event_type})")
            except Exception as e:
                logger.error(f"Failed to publish outbox event {event.id}: {e}")
                async with self.session_factory() as session:
                    await self._mark_failed(session, event, str(e))

        return published_count

    async def _get_unpublished_events(self, session: AsyncSession) -> list[OutboxEvent]:
        """Get unpublished events from database."""
        result = await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at)
            .limit(self.batch_size)
        )
        return list(result.scalars().all())

    async def _publish_event(self, channel: AbstractChannel, event: OutboxEvent) -> None:
        """Publish a single event to RabbitMQ."""
        if self._exchange is None:
            raise RuntimeError("Exchange not initialized")
        message = Message(
            body=event.payload_json.encode(),
            content_type="application/json",
            delivery_mode=2,  # Persistent
            headers={
                "event_type": event.event_type,
                "event_id": str(event.id),
            },
        )
        await self._exchange.publish(message, routing_key=event.event_type)

    async def _mark_published(self, session: AsyncSession, event: OutboxEvent) -> None:
        """Mark event as published."""
        from datetime import datetime
        db_event = await session.get(OutboxEvent, event.id)
        if db_event:
            db_event.published_at = datetime.utcnow()
            await session.commit()

    async def _mark_failed(self, session: AsyncSession, event: OutboxEvent, error: str) -> None:
        """Mark event as failed."""
        db_event = await session.get(OutboxEvent, event.id)
        if db_event:
            db_event.retry_count += 1
            db_event.last_error = error
            await session.commit()

    async def close(self) -> None:
        """Close the relay connections."""
        if self._channel and not self._channel.is_closed:
            await self._channel.close()
        if self.rabbitmq_connection and not self.rabbitmq_connection.is_closed:
            await self.rabbitmq_connection.close()


async def create_relay(session_factory: SessionFactory, rabbitmq_url: str | None = None) -> OutboxRelay:
    """Factory function to create and start an outbox relay."""
    relay = OutboxRelay(session_factory, rabbitmq_url=rabbitmq_url)
    return relay
