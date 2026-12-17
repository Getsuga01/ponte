"""Tests for Sync Service."""

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, delete
from uuid import uuid4
import json

from services.sync.main import app
from services.sync.models import SyncEvent, SyncDirection
from services.sync.reprocess import reprocess_event
from services.erp_sim.models import Order, OutboxEvent
from services.crm_sim.models import CRMOrder, ProcessedEvent
from shared.events import EventType, create_order_created_event, OrderCreatedParams
from services.sync.routes import get_db
from services.sync.consumers import SyncEventConsumer


@pytest.fixture
def override_db_session(sync_db_session):
    """Override the get_db dependency with test session."""

    async def _get_test_db():
        yield sync_db_session

    app.dependency_overrides[get_db] = _get_test_db
    yield
    app.dependency_overrides.clear()


@pytest.fixture(autouse=True)
async def clean_sync_tables(sync_db_session):
    """Clean sync tables before each test."""
    await sync_db_session.execute(delete(SyncEvent))
    await sync_db_session.commit()
    yield
    await sync_db_session.execute(delete(SyncEvent))
    await sync_db_session.commit()


@pytest.mark.asyncio
async def test_sync_erp_to_crm_creates_crm_order(override_db_session, sync_db_session, erp_db_session, crm_db_session):
    """Test that sync consumes ERP event and creates CRM order."""
    from services.sync.consumers import process_erp_order_created

    # Create an ERP order event
    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-SYNC-001",
            customer_external_id="CUST-SYNC-001",
            data={"total": 100.00, "items": [{"sku": "ABC", "qty": 1}]},
            idempotency_key="idem-sync-1",
        )
    )
    event.event_id = uuid4()

    # Process through sync consumer
    await process_erp_order_created(sync_db_session, event)

    # Verify CRM order was created
    result = await crm_db_session.execute(
        select(CRMOrder).where(CRMOrder.external_id == "ORD-SYNC-001")
    )
    crm_order = result.scalar_one_or_none()
    assert crm_order is not None
    assert crm_order.customer_external_id == "CUST-SYNC-001"


@pytest.mark.asyncio
async def test_sync_crm_to_erp_creates_erp_order(override_db_session, sync_db_session, erp_db_session, crm_db_session):
    """Test that sync consumes CRM event and creates ERP order (bidirectional)."""
    from services.sync.consumers import process_crm_order_created

    # Create a CRM order event (simulating CRM update)
    from shared.events import EventType, OrderCreated, OrderPayload
    event = OrderCreated(
        event_type=EventType.ORDER_CREATED,
        payload=OrderPayload(
            external_id="ORD-SYNC-002",
            customer_external_id="CUST-SYNC-002",
            data={"total": 200.00, "items": [{"sku": "XYZ", "qty": 2}]},
            idempotency_key="idem-sync-2",
        ),
    )
    event.event_id = uuid4()

    # Process through sync consumer (CRM -> ERP direction)
    await process_crm_order_created(sync_db_session, event)

    # Verify ERP order was created in the sync database (which has ERP tables)
    result = await sync_db_session.execute(
        select(Order).where(Order.external_id == "ORD-SYNC-002")
    )
    erp_order = result.scalar_one_or_none()
    assert erp_order is not None
    assert erp_order.customer_external_id == "CUST-SYNC-002"


@pytest.mark.asyncio
async def test_sync_records_sync_event(override_db_session, sync_db_session, erp_db_session, crm_db_session):
    """Test that sync records each sync operation in SyncEvent table."""
    from services.sync.consumers import process_erp_order_created

    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-SYNC-003",
            customer_external_id="CUST-SYNC-003",
            data={"total": 300.00},
            idempotency_key="idem-sync-3",
        )
    )
    event.event_id = uuid4()

    await process_erp_order_created(sync_db_session, event)

    # Verify SyncEvent was recorded
    result = await sync_db_session.execute(
        select(SyncEvent).where(SyncEvent.source_event_id == str(event.event_id))
    )
    sync_event = result.scalar_one_or_none()
    assert sync_event is not None
    assert sync_event.direction == SyncDirection.ERP_TO_CRM
    assert sync_event.status == "success"


@pytest.mark.asyncio
async def test_sync_idempotent_on_duplicate(override_db_session, sync_db_session, erp_db_session, crm_db_session):
    """Test that duplicate event_id is handled idempotently."""
    from services.sync.consumers import process_erp_order_created

    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-SYNC-004",
            customer_external_id="CUST-SYNC-004",
            data={"total": 400.00},
            idempotency_key="idem-sync-4",
        )
    )
    event_id = uuid4()
    event.event_id = event_id

    # Process twice
    await process_erp_order_created(sync_db_session, event)
    await process_erp_order_created(sync_db_session, event)

    # Should only have one CRM order
    result = await crm_db_session.execute(
        select(CRMOrder).where(CRMOrder.external_id == "ORD-SYNC-004")
    )
    orders = result.scalars().all()
    assert len(orders) == 1


@pytest.mark.asyncio
async def test_sync_handles_failure_records_error(override_db_session, sync_db_session):
    """Test that sync records failed events with error details."""
    from services.sync.consumers import _record_sync_event

    event_id = uuid4()
    await _record_sync_event(
        sync_db_session,
        source_event_id=str(event_id),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.ERP_TO_CRM,
        status="failed",
        error="Simulated failure",
        retry_count=3,
    )

    result = await sync_db_session.execute(
        select(SyncEvent).where(SyncEvent.source_event_id == str(event_id))
    )
    sync_event = result.scalar_one_or_none()
    assert sync_event is not None
    assert sync_event.status == "failed"
    assert sync_event.error == "Simulated failure"
    assert sync_event.retry_count == 3


@pytest.mark.asyncio
async def test_reprocess_endpoint(override_db_session, sync_db_session, crm_db_session):
    """Test POST /reprocess/{event_id} republishes event."""
    from services.sync.reprocess import reprocess_event
    from services.sync.models import SyncEvent, SyncDirection
    from shared.events import EventType

    # Create a failed sync event
    event_id = uuid4()
    sync_event = SyncEvent(
        source_event_id=str(event_id),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.ERP_TO_CRM,
        status="failed",
        error="Original error",
        retry_count=2,
    )
    sync_db_session.add(sync_event)
    await sync_db_session.commit()

    # Reprocess
    result = await reprocess_event(sync_db_session, str(event_id))
    assert result["status"] == "reprocessing"

    # Verify sync event was updated
    result = await sync_db_session.execute(
        select(SyncEvent).where(SyncEvent.source_event_id == str(event_id))
    )
    updated = result.scalar_one()
    assert updated.status == "pending"
    assert updated.retry_count == 3  # incremented


@pytest.mark.asyncio
async def test_dashboard_endpoint_returns_html(override_db_session):
    """Test GET /dashboard returns HTML dashboard."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        assert "text/html" in response.headers.get("content-type", "")
        assert "Failed Events" in response.text
        # Reprocess button only appears when there are failed events


@pytest.mark.asyncio
async def test_dashboard_shows_failed_events(override_db_session, sync_db_session):
    """Test dashboard displays failed events with retry count."""
    from services.sync.models import SyncEvent, SyncDirection
    from shared.events import EventType

    # Create failed sync events
    for i in range(3):
        sync_event = SyncEvent(
            source_event_id=str(uuid4()),
            event_type=EventType.ORDER_CREATED.value,
            direction=SyncDirection.ERP_TO_CRM,
            status="failed",
            error=f"Error {i}",
            retry_count=i + 1,
        )
        sync_db_session.add(sync_event)
    await sync_db_session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        # Should show all 3 failed events
        assert "Error 0" in response.text
        assert "Error 1" in response.text
        assert "Error 2" in response.text
        # Should show retry counts
        assert "1" in response.text
        assert "2" in response.text
        assert "3" in response.text