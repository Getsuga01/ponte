"""Sync Service consumers for bidirectional synchronization."""

import json
import logging
from contextlib import asynccontextmanager
from uuid import UUID
from collections.abc import AsyncGenerator, Callable
from typing import Any

from aio_pika import connect_robust, ExchangeType, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractIncomingMessage, AbstractQueue
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.sync.models import SyncEvent, SyncDirection, Base
from services.erp_sim.models import Order, OutboxEvent
from services.crm_sim.models import CRMOrder, CRMCustomer, ProcessedEvent
from shared.events import Event, EventType, OrderPayload, CustomerPayload, OrderCreatedParams, CustomerCreatedParams
from shared.config import get_sync_config

config = get_sync_config()
logger = logging.getLogger(__name__)

SessionFactory = Callable[[], AsyncSession]


async def _record_sync_event(
    session: AsyncSession,
    source_event_id: str,
    event_type: str,
    direction: SyncDirection,
    status: str = "pending",
    error: str | None = None,
    retry_count: int = 0,
) -> SyncEvent:
    """Record a sync event."""
    sync_event = SyncEvent(
        source_event_id=source_event_id,
        event_type=event_type,
        direction=direction,
        status=status,
        error=error,
        retry_count=retry_count,
    )
    session.add(sync_event)
    await session.commit()
    await session.refresh(sync_event)
    return sync_event


async def _is_sync_processed(session: AsyncSession, source_event_id: str) -> bool:
    """Check if a source event has already been synced."""
    result = await session.execute(
        select(SyncEvent).where(SyncEvent.source_event_id == source_event_id)
    )
    return result.scalar_one_or_none() is not None


async def process_erp_order_created(session: AsyncSession, event: Event) -> None:
    """Process ERP OrderCreated event -> create CRM order (ERP to CRM)."""
    event_id = str(event.event_id)

    # Idempotency check
    if await _is_sync_processed(session, event_id):
        logger.info(f"Event {event_id} already synced, skipping")
        return

    payload = event.payload
    if not isinstance(payload, dict):
        payload = payload.model_dump() if hasattr(payload, 'model_dump') else dict(payload)

    external_id = str(payload.get("external_id", ""))
    customer_external_id = str(payload.get("customer_external_id", ""))
    data = payload.get("data", {})

    # Check if CRM order exists
    from services.crm_sim.models import CRMOrder
    result = await session.execute(
        select(CRMOrder).where(CRMOrder.external_id == external_id)
    )
    existing = result.scalar_one_or_none()

    if existing:
        existing.customer_external_id = customer_external_id
        existing.data_json = json.dumps(data)
    else:
        order = CRMOrder(
            external_id=external_id,
            customer_external_id=customer_external_id,
            data_json=json.dumps(data),
        )
        session.add(order)

    await session.commit()
    await _record_sync_event(
        session, event_id, EventType.ORDER_CREATED.value,
        SyncDirection.ERP_TO_CRM, "success"
    )
    logger.info(f"Synced ERP->CRM order {external_id}")


async def process_crm_order_created(session: AsyncSession, event: Event) -> None:
    """Process CRM OrderCreated event -> create ERP order (CRM to ERP)."""
    event_id = str(event.event_id)

    # Idempotency check
    if await _is_sync_processed(session, event_id):
        logger.info(f"Event {event_id} already synced, skipping")
        return

    payload = event.payload
    if not isinstance(payload, dict):
        payload = payload.model_dump() if hasattr(payload, 'model_dump') else dict(payload)

    external_id = str(payload.get("external_id", ""))
    customer_external_id = str(payload.get("customer_external_id", ""))
    data = payload.get("data", {})

    # Check if ERP order exists
    from services.erp_sim.models import Order
    result = await session.execute(
        select(Order).where(Order.external_id == external_id)
    )
    existing = result.scalar_one_or_none()

    if existing:
        existing.customer_external_id = customer_external_id
        existing.data_json = json.dumps(data)
    else:
        order = Order(
            external_id=external_id,
            customer_external_id=customer_external_id,
            data_json=json.dumps(data),
            idempotency_key=f"sync-{event_id}",
        )
        session.add(order)

        # Also create outbox event for ERP->CRM propagation
        from services.erp_sim.outbox import write_outbox_event
        from shared.events import create_order_created_event
        outbox_event = create_order_created_event(
            OrderCreatedParams(
                external_id=external_id,
                customer_external_id=customer_external_id,
                data=data,
                idempotency_key=f"sync-{event_id}",
            )
        )
        await write_outbox_event(session, outbox_event)

    await session.commit()
    await _record_sync_event(
        session, event_id, EventType.ORDER_CREATED.value,
        SyncDirection.CRM_TO_ERP, "success"
    )
    logger.info(f"Synced CRM->ERP order {external_id}")


class SyncEventConsumer:
    """Consumer for bidirectional sync events."""

    MAX_RETRIES = 5
    RETRY_DELAYS = [1, 2, 4, 8, 16]

    def __init__(
        self,
        session_factory: SessionFactory,
        rabbitmq_url: str | None = None,
    ):
        self.session_factory = session_factory
        self.rabbitmq_url = rabbitmq_url or config.rabbitmq_url
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._erp_queue: AbstractQueue | None = None
        self._crm_queue: AbstractQueue | None = None

        # Event handlers
        self._handlers = {
            "order.created": {
                "erp": process_erp_order_created,
                "crm": process_crm_order_created,
            },
        }

    async def _ensure_connection(self) -> AbstractChannel:
        """Ensure RabbitMQ connection and channels."""
        if self._channel is None or getattr(self._channel, "is_closed", True):
            if self._connection is None or getattr(self._connection, "is_closed", True):
                self._connection = await connect_robust(self.rabbitmq_url)
            self._channel = await self._connection.channel()
            await self._channel.set_qos(prefetch_count=10)

            # Declare ERP exchange and queue
            erp_exchange = await self._channel.declare_exchange(
                "erp.events",
                ExchangeType.TOPIC,
                durable=True,
            )
            self._erp_queue = await self._channel.declare_queue(
                "sync.erp.events",
                durable=True,
            )
            await self._erp_queue.bind(erp_exchange, routing_key="order.created")
            await self._erp_queue.bind(erp_exchange, routing_key="customer.created")

            # Declare CRM exchange and queue
            crm_exchange = await self._channel.declare_exchange(
                "crm.events",
                ExchangeType.TOPIC,
                durable=True,
            )
            self._crm_queue = await self._channel.declare_queue(
                "sync.crm.events",
                durable=True,
            )
            await self._crm_queue.bind(crm_exchange, routing_key="order.created")
            await self._crm_queue.bind(crm_exchange, routing_key="customer.created")

        return self._channel

    async def start_consuming(self) -> None:
        """Start consuming from both ERP and CRM queues."""
        await self._ensure_connection()
        if self._erp_queue is not None:
            await self._erp_queue.consume(self._on_erp_message, no_ack=False)
        if self._crm_queue is not None:
            await self._crm_queue.consume(self._on_crm_message, no_ack=False)
        logger.info("Sync consumer started (ERP + CRM queues)")

    async def _on_erp_message(self, message: AbstractIncomingMessage) -> None:
        """Handle ERP -> CRM messages."""
        async with message.process(requeue=False):
            try:
                await self._process_with_retry(message, "erp")
            except Exception as e:
                logger.error(f"Failed ERP message after retries: {e}")

    async def _on_crm_message(self, message: AbstractIncomingMessage) -> None:
        """Handle CRM -> ERP messages."""
        async with message.process(requeue=False):
            try:
                await self._process_with_retry(message, "crm")
            except Exception as e:
                logger.error(f"Failed CRM message after retries: {e}")

    async def _process_with_retry(self, message: AbstractIncomingMessage, source: str) -> None:
        """Process message with exponential backoff retry."""
        event_data = json.loads(message.body.decode())
        event_type = message.routing_key
        event_id_str = message.headers.get("event_id", "unknown") if message.headers else "unknown"
        try:
            event_id = UUID(event_id_str)
        except ValueError:
            event_id = UUID(int=0)

        last_error: Exception | None = None

        for attempt in range(self.MAX_RETRIES + 1):
            try:
                async with self.session_factory() as session:
                    event = self._deserialize_event(event_type, event_data)
                    event.event_id = event_id

                    handler_map = self._handlers.get(event_type, {})
                    handler = handler_map.get(source)
                    if handler:
                        await handler(session, event)
                    else:
                        logger.warning(f"No handler for {event_type} from {source}")

                logger.info(f"Successfully synced {event_type} from {source}")
                return

            except Exception as e:
                last_error = e
                if attempt < self.MAX_RETRIES:
                    delay = self.RETRY_DELAYS[attempt] if attempt < len(self.RETRY_DELAYS) else 16
                    logger.warning(f"Attempt {attempt + 1} failed for {event_id}: {e}. Retrying in {delay}s...")
                    import asyncio
                    await asyncio.sleep(delay)
                else:
                    logger.error(f"All {self.MAX_RETRIES + 1} attempts failed for {event_id}")

        # Record failure
        async with self.session_factory() as session:
            await _record_sync_event(
                session,
                str(event_id),
                event_type,
                SyncDirection.ERP_TO_CRM if source == "erp" else SyncDirection.CRM_TO_ERP,
                "failed",
                error=str(last_error) if last_error else "Unknown error",
                retry_count=self.MAX_RETRIES,
            )
        if last_error:
            raise last_error
        raise RuntimeError("Max retries exceeded")

    def _deserialize_event(self, event_type: str, data: dict) -> Event:
        """Deserialize event from message data."""
        from shared.events import OrderCreated, CustomerCreated, OrderPayload, CustomerPayload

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
        elif event_type == EventType.CUSTOMER_CREATED.value:
            customer_payload = CustomerPayload(**payload)
            return CustomerCreated(
                event_type=EventType.CUSTOMER_CREATED,
                payload=customer_payload,
                trace_id=trace_id,
                span_id=span_id,
            )
        raise ValueError(f"Unknown event type: {event_type}")

    async def close(self) -> None:
        """Close connections."""
        if self._channel and not self._channel.is_closed:
            await self._channel.close()
        if self._connection and not self._connection.is_closed:
            await self._connection.close()


@asynccontextmanager
async def create_sync_consumer(
    session_factory: SessionFactory,
    rabbitmq_url: str | None = None,
) -> AsyncGenerator[SyncEventConsumer, None]:
    """Factory to create sync consumer."""
    consumer = SyncEventConsumer(session_factory, rabbitmq_url=rabbitmq_url)
    try:
        yield consumer
    finally:
        await consumer.close()