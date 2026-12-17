"""Tests for Outbox Relay."""

from contextlib import asynccontextmanager
from datetime import datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import delete, select

from services.erp_sim.models import OutboxEvent
from services.erp_sim.outbox_relay import OutboxRelay
from shared.events import EventType


@pytest.fixture
def mock_rabbitmq_connection():
    """Mock RabbitMQ connection and channel."""
    mock_connection = AsyncMock()
    mock_channel = AsyncMock()
    mock_exchange = AsyncMock()
    mock_connection.channel.return_value = mock_channel
    mock_channel.declare_exchange.return_value = mock_exchange
    mock_connection.is_closed = False
    mock_channel.is_closed = False
    return mock_connection, mock_channel, mock_exchange


@pytest.fixture
def session_factory(erp_session_factory):
    """Create a session factory that mimics async_sessionmaker."""

    @asynccontextmanager
    async def _factory():
        async with erp_session_factory() as session:
            yield session

    return _factory


@pytest.fixture
def db_session(erp_session_factory):
    """Provide a database session for ERP tests."""
    return erp_session_factory


@pytest.fixture(autouse=True)
async def clean_outbox(db_session):
    """Clean outbox table before each test."""
    async with db_session() as session:
        await session.execute(delete(OutboxEvent))
        await session.commit()
    yield
    async with db_session() as session:
        await session.execute(delete(OutboxEvent))
        await session.commit()


@pytest.mark.asyncio
async def test_outbox_relay_publishes_unpublished_events(session_factory, mock_rabbitmq_connection, db_session):
    """Test that outbox relay publishes unpublished events to RabbitMQ."""
    mock_connection, mock_channel, mock_exchange = mock_rabbitmq_connection

    # Create unpublished outbox events
    async with db_session() as session:
        event1 = OutboxEvent(
            id=uuid4(),
            event_type=EventType.ORDER_CREATED.value,
            payload_json='{"external_id": "ORD-001", "data": {}}',
            created_at=datetime.utcnow(),
        )
        event2 = OutboxEvent(
            id=uuid4(),
            event_type=EventType.CUSTOMER_CREATED.value,
            payload_json='{"external_id": "CUST-001", "data": {}}',
            created_at=datetime.utcnow(),
        )
        session.add_all([event1, event2])
        await session.commit()

    # Run relay with mocked connection
    relay = OutboxRelay(session_factory, rabbitmq_connection=mock_connection)
    await relay.process_batch()

    # Verify events were published
    assert mock_exchange.publish.call_count == 2

    # Verify events marked as published
    async with db_session() as session:
        result = await session.execute(
            select(OutboxEvent).where(OutboxEvent.id.in_([event1.id, event2.id]))
        )
        events = result.scalars().all()
        for event in events:
            assert event.published_at is not None


@pytest.mark.asyncio
async def test_outbox_relay_skips_published_events(session_factory, mock_rabbitmq_connection, db_session):
    """Test that outbox relay skips already published events."""
    mock_connection, mock_channel, mock_exchange = mock_rabbitmq_connection

    async with db_session() as session:
        event = OutboxEvent(
            id=uuid4(),
            event_type=EventType.ORDER_CREATED.value,
            payload_json='{"external_id": "ORD-001", "data": {}}',
            created_at=datetime.utcnow(),
            published_at=datetime.utcnow(),  # Already published
        )
        session.add(event)
        await session.commit()

    relay = OutboxRelay(session_factory, rabbitmq_connection=mock_connection)
    await relay.process_batch()

    # Should not publish already published event
    mock_exchange.publish.assert_not_called()


@pytest.mark.asyncio
async def test_outbox_relay_handles_publish_failure(session_factory, mock_rabbitmq_connection, db_session):
    """Test that outbox relay handles publish failures gracefully."""
    mock_connection, mock_channel, mock_exchange = mock_rabbitmq_connection
    mock_exchange.publish.side_effect = Exception("Connection failed")

    async with db_session() as session:
        event = OutboxEvent(
            id=uuid4(),
            event_type=EventType.ORDER_CREATED.value,
            payload_json='{"external_id": "ORD-001", "data": {}}',
            created_at=datetime.utcnow(),
        )
        session.add(event)
        await session.commit()

    relay = OutboxRelay(session_factory, rabbitmq_connection=mock_connection)
    await relay.process_batch()

    # Event should not be marked as published
    async with db_session() as session:
        result = await session.execute(select(OutboxEvent).where(OutboxEvent.id == event.id))
        updated_event = result.scalar_one()
        assert updated_event.published_at is None
        assert updated_event.retry_count == 1
        assert "Connection failed" in updated_event.last_error
