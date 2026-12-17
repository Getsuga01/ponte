"""CRM Simulator event consumers with idempotency and retry/DLQ."""

import json
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from collections.abc import Callable as ABCCallable
from contextlib import asynccontextmanager

from aio_pika import ExchangeType, Message, connect_robust
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractIncomingMessage, AbstractQueue
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from services.crm_sim.models import CRMCustomer, CRMOrder, ProcessedEvent
from shared.config import get_crm_config
from shared.events import CustomerCreatedParams, Event, EventType, OrderCreatedParams

config = get_crm_config()
logger = logging.getLogger(__name__)

# Type alias for session factory
SessionFactory = ABCCallable[[], AsyncSession]


async def _is_event_processed(session: AsyncSession, event_id: str) -> bool:
    """Check if an event has already been processed."""
    result = await session.execute(
        select(ProcessedEvent).where(ProcessedEvent.event_id == event_id)
    )
    return result.scalar_one_or_none() is not None


async def _mark_event_processed(
    session: AsyncSession,
    event_id: str,
    event_type: str,
    error: str | None = None,
    retry_count: int = 0,
) -> None:
    """Record that an event has been processed."""
    processed = ProcessedEvent(
        event_id=event_id,
        event_type=event_type,
        retry_count=retry_count,
        last_error=error,
    )
    session.add(processed)
    await session.commit()


async def _record_processed_event(
    session: AsyncSession,
    event_id: str,
    event_type: str,
    error: str | None = None,
    retry_count: int = 0,
) -> None:
    """Record a processed event (for DLQ tracking)."""
    await _mark_event_processed(session, event_id, event_type, error, retry_count)


async def process_order_created(session: AsyncSession, event: Event) -> None:
    """Process OrderCreated event - create or update CRM order."""
    event_id = str(event.event_id)

    # Check idempotency
    if await _is_event_processed(session, event_id):
        logger.info(f"Event {event_id} already processed, skipping")
        return

    payload: dict = event.payload
    if not isinstance(payload, dict):
        payload = payload.model_dump() if hasattr(payload, 'model_dump') else dict(payload)

    external_id = str(payload.get("external_id", ""))
    customer_external_id = str(payload.get("customer_external_id", ""))
    data = payload.get("data", {})

    # Check if order already exists (by external_id)
    result = await session.execute(
        select(CRMOrder).where(CRMOrder.external_id == external_id)
    )
    existing_order = result.scalar_one_or_none()

    if existing_order:
        # Update existing order
        existing_order.customer_external_id = customer_external_id
        existing_order.data_json = json.dumps(data)
    else:
        # Create new order
        order = CRMOrder(
            external_id=external_id,
            customer_external_id=customer_external_id,
            data_json=json.dumps(data),
        )
        session.add(order)

    await session.commit()
    await _mark_event_processed(session, event_id, EventType.ORDER_CREATED.value)
    logger.info(f"Processed OrderCreated event {event_id} for order {external_id}")


async def process_customer_created(session: AsyncSession, event: Event) -> None:
    """Process CustomerCreated event - create or update CRM customer."""
    event_id = str(event.event_id)

    # Check idempotency
    if await _is_event_processed(session, event_id):
        logger.info(f"Event {event_id} already processed, skipping")
        return

    payload: dict = event.payload
    if not isinstance(payload, dict):
        payload = payload.model_dump() if hasattr(payload, 'model_dump') else dict(payload)

    external_id = str(payload.get("external_id", ""))
    data = payload.get("data", {})

    # Check if customer already exists (by external_id)
    result = await session.execute(
        select(CRMCustomer).where(CRMCustomer.external_id == external_id)
    )
    existing_customer = result.scalar_one_or_none()

    if existing_customer:
        # Update existing customer
        existing_customer.data_json = json.dumps(data)
    else:
        # Create new customer
        customer = CRMCustomer(
            external_id=external_id,
            data_json=json.dumps(data),
        )
        session.add(customer)

    await session.commit()
    await _mark_event_processed(session, event_id, EventType.CUSTOMER_CREATED.value)
    logger.info(f"Processed CustomerCreated event {event_id} for customer {external_id}")


class CRMEventConsumer:
    """Consumer for CRM events with retry and DLQ support."""

    MAX_RETRIES = 5
    RETRY_DELAYS = [1, 2, 4, 8, 16]  # seconds

    def __init__(
        self,
        session_factory: SessionFactory,
        rabbitmq_url: str | None = None,
    ):
        self.session_factory = session_factory
        self.rabbitmq_url = rabbitmq_url or config.rabbitmq_url
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._queue: AbstractQueue | None = None

        # Event handlers
        self._handlers = {
            EventType.ORDER_CREATED: process_order_created,
            EventType.CUSTOMER_CREATED: process_customer_created,
        }

    async def _ensure_connection(self) -> AbstractChannel:
        """Ensure RabbitMQ connection and channel are established."""
        if self._channel is None or getattr(self._channel, "is_closed", True):
            if self._connection is None or getattr(self._connection, "is_closed", True):
                self._connection = await connect_robust(self.rabbitmq_url)
            self._channel = await self._connection.channel()
            await self._channel.set_qos(prefetch_count=10)

            # Declare exchange
            exchange = await self._channel.declare_exchange(
                "erp.events",
                ExchangeType.TOPIC,
                durable=True,
            )

            # Declare queue and bind to exchange
            self._queue = await self._channel.declare_queue(
                "crm.events",
                durable=True,
            )
            await self._queue.bind(exchange, routing_key="order.created")
            await self._queue.bind(exchange, routing_key="customer.created")

            # Declare DLQ
            await self._channel.declare_queue(
                "crm.events.dlq",
                durable=True,
            )

        return self._channel

    async def start_consuming(self) -> None:
        """Start consuming messages from the queue."""
        await self._ensure_connection()
        if self._queue is not None:
            await self._queue.consume(self._on_message, no_ack=False)
        logger.info("CRM consumer started")

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        """Handle incoming message with retry logic."""
        async with message.process(requeue=False):
            try:
                await self._process_message_with_retry(message)
            except Exception as e:
                logger.error(f"Failed to process message after retries: {e}")
                await self._send_to_dlq(message, str(e))

    async def _process_message_with_retry(self, message: AbstractIncomingMessage) -> None:
        """Process message with exponential backoff retry."""
        event_data = json.loads(message.body.decode())
        event_type = message.routing_key
        event_id_str = message.headers.get("event_id", "unknown") if message.headers else "unknown"
        from uuid import UUID
        try:
            event_id = UUID(event_id_str)
        except ValueError:
            event_id = UUID(int=0)  # placeholder

        last_error: Exception | None = None

        for attempt in range(self.MAX_RETRIES + 1):
            try:
                async with self.session_factory() as session:
                    # Reconstruct event from message
                    event = self._deserialize_event(event_type, event_data)
                    event.event_id = event_id

                    handler = self._handlers.get(event_type)
                    if handler:
                        await handler(session, event)
                    else:
                        logger.warning(f"No handler for event type: {event_type}")

                logger.info(f"Successfully processed {event_type} event {event_id}")
                return

            except Exception as e:
                last_error = e
                if attempt < self.MAX_RETRIES:
                    delay = self.RETRY_DELAYS[attempt] if attempt < len(self.RETRY_DELAYS) else 16
                    logger.warning(
                        f"Attempt {attempt + 1} failed for {event_id}: {e}. "
                        f"Retrying in {delay}s..."
                    )
                    import asyncio
                    await asyncio.sleep(delay)
                else:
                    logger.error(f"All {self.MAX_RETRIES + 1} attempts failed for {event_id}")

        # All retries exhausted - record in DLQ
        async with self.session_factory() as session:
            await _record_processed_event(
                session,
                str(event_id),
                event_type,
                error=str(last_error) if last_error else "Unknown error",
                retry_count=self.MAX_RETRIES,
            )
        if last_error:
            raise last_error
        raise RuntimeError("Max retries exceeded")

    def _deserialize_event(self, event_type: str, data: dict) -> Event:
        """Deserialize event from message data."""
        from datetime import datetime
        from uuid import UUID

        from shared.events import (
            CustomerCreated,
            CustomerPayload,
            OrderCreated,
            OrderPayload,
        )

        payload = data.get("payload", data)
        if isinstance(payload, str):
            payload = json.loads(payload)

        trace_id = data.get("trace_id")
        span_id = data.get("span_id")

        if event_type == EventType.ORDER_CREATED.value:
            order_payload = OrderPayload(**payload)
            return OrderCreated(
                event_type=EventType.ORDER_CREATED,
                payload=order_payload,
                trace_id=trace_id,
                span_id=span_id,
            )
        if event_type == EventType.CUSTOMER_CREATED.value:
            customer_payload = CustomerPayload(**payload)
            return CustomerCreated(
                event_type=EventType.CUSTOMER_CREATED,
                payload=customer_payload,
                trace_id=trace_id,
                span_id=span_id,
            )
        raise ValueError(f"Unknown event type: {event_type}")

    async def _send_to_dlq(self, message: AbstractIncomingMessage, error: str) -> None:
        """Send failed message to dead letter queue."""
        if self._channel is None:
            return

        dlq_exchange = await self._channel.declare_exchange(
            "crm.events.dlq",
            ExchangeType.DIRECT,
            durable=True,
        )

        dlq_message = Message(
            body=message.body,
            content_type="application/json",
            delivery_mode=2,
            headers={
                **(message.headers or {}),
                "x-original-routing-key": message.routing_key,
                "x-error": error,
                "x-retry-count": str(self.MAX_RETRIES),
            },
        )
        await dlq_exchange.publish(dlq_message, routing_key="dlq")
        logger.info(f"Sent message to DLQ: {message.routing_key}")

    async def close(self) -> None:
        """Close the consumer connections."""
        if self._channel and not self._channel.is_closed:
            await self._channel.close()
        if self._connection and not self._connection.is_closed:
            await self._connection.close()


@asynccontextmanager
async def create_consumer(
    session_factory: SessionFactory,
    rabbitmq_url: str | None = None,
) -> AsyncGenerator[CRMEventConsumer, None]:
    """Factory function to create and start a CRM event consumer."""
    consumer = CRMEventConsumer(session_factory, rabbitmq_url=rabbitmq_url)
    try:
        yield consumer
    finally:
        await consumer.close()
