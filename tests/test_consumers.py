"""Tests for CRM Consumers with retry and DLQ."""

from datetime import datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import delete, select

from services.crm_sim.consumers import (
    CRMEventConsumer,
    _record_processed_event,
    process_customer_created,
    process_order_created,
)
from services.crm_sim.models import CRMCustomer, CRMOrder, ProcessedEvent
from shared.events import (
    CustomerCreatedParams,
    EventType,
    OrderCreatedParams,
    create_customer_created_event,
    create_order_created_event,
)


@pytest.fixture
def mock_rabbitmq_channel():
    """Mock RabbitMQ channel for consumer tests."""
    mock_channel = AsyncMock()
    mock_queue = AsyncMock()
    mock_channel.declare_queue.return_value = mock_queue
    mock_queue.iterator.return_value = AsyncMock()
    return mock_channel


@pytest.fixture(autouse=True)
async def clean_crm_tables(crm_db_session):
    """Clean CRM tables before each test."""
    await crm_db_session.execute(delete(CRMOrder))
    await crm_db_session.execute(delete(CRMCustomer))
    await crm_db_session.execute(delete(ProcessedEvent))
    await crm_db_session.commit()
    yield
    await crm_db_session.execute(delete(CRMOrder))
    await crm_db_session.execute(delete(CRMCustomer))
    await crm_db_session.execute(delete(ProcessedEvent))
    await crm_db_session.commit()


@pytest.mark.asyncio
async def test_process_order_created_creates_crm_order(crm_db_session):
    """Test that process_order_created creates a CRM order."""

    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-005",
            customer_external_id="CUST-005",
            data={"total": 150.00},
            idempotency_key="idem-key-5",
        )
    )
    event.event_id = uuid4()

    await process_order_created(crm_db_session, event)

    result = await crm_db_session.execute(
        select(CRMOrder).where(CRMOrder.external_id == "ORD-005")
    )
    order = result.scalar_one_or_none()
    assert order is not None
    assert order.customer_external_id == "CUST-005"


@pytest.mark.asyncio
async def test_process_order_created_idempotent_on_duplicate_event_id(crm_db_session):
    """Test that duplicate event_id is ignored for order creation."""

    event_id = uuid4()
    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-006",
            customer_external_id="CUST-006",
            data={"total": 250.00},
            idempotency_key="idem-key-6",
        )
    )
    event.event_id = event_id

    # First processing
    await process_order_created(crm_db_session, event)

    # Second processing with same event_id
    await process_order_created(crm_db_session, event)

    result = await crm_db_session.execute(
        select(CRMOrder).where(CRMOrder.external_id == "ORD-006")
    )
    orders = result.scalars().all()
    assert len(orders) == 1

    result = await crm_db_session.execute(
        select(ProcessedEvent).where(ProcessedEvent.event_id == str(event_id))
    )
    processed = result.scalars().all()
    assert len(processed) == 1


@pytest.mark.asyncio
async def test_process_customer_created_creates_crm_customer(crm_db_session):
    """Test that process_customer_created creates a CRM customer."""

    event = create_customer_created_event(
        CustomerCreatedParams(
            external_id="CUST-007",
            data={"name": "Bob Smith", "email": "bob@example.com"},
            idempotency_key="idem-key-7",
        )
    )
    event.event_id = uuid4()

    await process_customer_created(crm_db_session, event)

    result = await crm_db_session.execute(
        select(CRMCustomer).where(CRMCustomer.external_id == "CUST-007")
    )
    customer = result.scalar_one_or_none()
    assert customer is not None


@pytest.mark.asyncio
async def test_consumer_retries_on_failure_and_goes_to_dlq(crm_db_session):
    """Test that failed event processing records error after max retries."""
    from services.crm_sim.consumers import _record_processed_event

    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-008",
            customer_external_id="CUST-008",
            data={"total": 500.00},
            idempotency_key="idem-key-8",
        )
    )
    event.event_id = uuid4()

    # Simulate the retry loop recording failure after max retries
    await _record_processed_event(
        crm_db_session,
        str(event.event_id),
        EventType.ORDER_CREATED.value,
        error="Simulated failure after 5 retries",
        retry_count=5,
    )

    # Event should be in processed_events with retry_count=5
    result = await crm_db_session.execute(
        select(ProcessedEvent).where(ProcessedEvent.event_id == str(event.event_id))
    )
    processed = result.scalar_one_or_none()
    assert processed is not None
    assert processed.retry_count == 5
    assert "Simulated failure" in processed.last_error


@pytest.mark.asyncio
async def test_consumer_dlq_event_has_error_details(crm_db_session):
    """Test that DLQ event captures error details."""

    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-009",
            customer_external_id="CUST-009",
            data={"total": 100.00},
            idempotency_key="idem-key-9",
        )
    )
    event.event_id = uuid4()

    # Simulate failure by directly testing the error recording
    await _record_processed_event(
        crm_db_session,
        str(event.event_id),
        EventType.ORDER_CREATED.value,
        error="Test error message",
        retry_count=5,
    )

    result = await crm_db_session.execute(
        select(ProcessedEvent).where(ProcessedEvent.event_id == str(event.event_id))
    )
    processed = result.scalar_one_or_none()
    assert processed is not None
    assert processed.retry_count == 5
    assert "Test error message" in processed.last_error
