"""Tests for Sync Dashboard."""

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from uuid import uuid4

from services.sync.main import app
from services.sync.models import SyncEvent, SyncDirection
from services.sync.routes import get_db
from shared.events import EventType


@pytest.fixture
def override_db_session(sync_db_session):
    """Override the get_db dependency with test session."""

    async def _get_test_db():
        yield sync_db_session

    app.dependency_overrides[get_db] = _get_test_db
    yield
    app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_dashboard_returns_html(override_db_session):
    """Test GET /dashboard returns HTML."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        assert "text/html" in response.headers.get("content-type", "")
        assert "Ponte Sync Dashboard" in response.text
        assert "Total Events" in response.text


@pytest.mark.asyncio
async def test_dashboard_shows_stats(override_db_session, sync_db_session):
    """Test dashboard displays correct statistics."""
    # Create some sync events
    for i in range(3):
        sync_db_session.add(SyncEvent(
            source_event_id=str(uuid4()),
            event_type=EventType.ORDER_CREATED.value,
            direction=SyncDirection.ERP_TO_CRM,
            status="success",
        ))
    sync_db_session.add(SyncEvent(
        source_event_id=str(uuid4()),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.CRM_TO_ERP,
        status="failed",
        error="Test error",
        retry_count=2,
    ))
    sync_db_session.add(SyncEvent(
        source_event_id=str(uuid4()),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.ERP_TO_CRM,
        status="pending",
    ))
    await sync_db_session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        assert "Total Events" in response.text
        assert "3" in response.text  # 3 success
        assert "1" in response.text  # 1 failed
        assert "1" in response.text  # 1 pending


@pytest.mark.asyncio
async def test_dashboard_shows_failed_events_table(override_db_session, sync_db_session):
    """Test dashboard table shows failed events with retry count and error."""
    event_id = uuid4()
    sync_db_session.add(SyncEvent(
        source_event_id=str(event_id),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.ERP_TO_CRM,
        status="failed",
        error="Connection timeout",
        retry_count=3,
    ))
    await sync_db_session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        assert "Connection timeout" in response.text
        assert str(event_id)[:8] in response.text
        assert "3" in response.text  # retry count
        assert "ERP_TO_CRM" in response.text or "erp_to_crm" in response.text


@pytest.mark.asyncio
async def test_dashboard_reprocess_button(override_db_session, sync_db_session):
    """Test dashboard has reprocess button for failed events."""
    event_id = uuid4()
    sync_db_session.add(SyncEvent(
        source_event_id=str(event_id),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.ERP_TO_CRM,
        status="failed",
        error="Test error",
        retry_count=1,
    ))
    await sync_db_session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        assert "Reprocess" in response.text
        assert f'hx-post="/reprocess/{event_id}"' in response.text


@pytest.mark.asyncio
async def test_dashboard_no_failed_events(override_db_session, sync_db_session):
    """Test dashboard shows empty state when no failed events."""
    sync_db_session.add(SyncEvent(
        source_event_id=str(uuid4()),
        event_type=EventType.ORDER_CREATED.value,
        direction=SyncDirection.ERP_TO_CRM,
        status="success",
    ))
    await sync_db_session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dashboard")
        assert response.status_code == 200
        assert "No failed events" in response.text or "healthy" in response.text


@pytest.mark.asyncio
async def test_reprocess_endpoint_updates_status(override_db_session, sync_db_session):
    """Test POST /reprocess/{event_id} updates event status."""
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

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/reprocess/{event_id}")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "reprocessing"
        assert data["retry_count"] == 3

    # Verify database updated
    result = await sync_db_session.execute(
        select(SyncEvent).where(SyncEvent.source_event_id == str(event_id))
    )
    updated = result.scalar_one()
    assert updated.status == "pending"
    assert updated.retry_count == 3


@pytest.mark.asyncio
async def test_api_sync_events_endpoint(override_db_session, sync_db_session):
    """Test GET /api/sync-events returns filtered events."""
    # Create test events
    for i in range(3):
        sync_db_session.add(SyncEvent(
            source_event_id=str(uuid4()),
            event_type=EventType.ORDER_CREATED.value,
            direction=SyncDirection.ERP_TO_CRM,
            status="success" if i < 2 else "failed",
        ))
    await sync_db_session.commit()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # Test all events
        response = await client.get("/api/sync-events")
        assert response.status_code == 200
        data = response.json()
        assert len(data) == 3

        # Test filter by status
        response = await client.get("/api/sync-events?status_filter=failed")
        assert response.status_code == 200
        data = response.json()
        assert len(data) == 1
        assert data[0]["status"] == "failed"

        # Test filter by direction
        response = await client.get("/api/sync-events?direction=erp_to_crm")
        assert response.status_code == 200
        data = response.json()
        assert all(e["direction"] == "erp_to_crm" for e in data)