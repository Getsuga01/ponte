"""Tests for CRM Simulator."""

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from services.crm_sim.main import app
from services.crm_sim.models import CRMCustomer, CRMOrder, ProcessedEvent
from services.crm_sim.routes import get_db
from shared.events import (
    CustomerCreatedParams,
    EventType,
    OrderCreatedParams,
    create_customer_created_event,
    create_order_created_event,
)


@pytest.fixture
def override_db_session(crm_db_session):
    """Override the get_db dependency with test session."""

    async def _get_test_db():
        yield crm_db_session

    app.dependency_overrides[get_db] = _get_test_db
    yield
    app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_get_customer(override_db_session, crm_db_session):
    """Test GET /customers/{id} returns customer."""
    # Create a customer directly in DB
    import json
    from uuid import uuid4
    customer = CRMCustomer(
        id=uuid4(),
        external_id="CUST-001",
        data_json=json.dumps({"name": "John Doe", "email": "john@example.com"}),
    )
    crm_db_session.add(customer)
    await crm_db_session.commit()
    await crm_db_session.refresh(customer)
    customer_id = customer.id

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/customers/{customer_id}")
        assert response.status_code == 200
        data = response.json()
        assert data["external_id"] == "CUST-001"
        assert data["data"]["name"] == "John Doe"


@pytest.mark.asyncio
async def test_get_customer_not_found(override_db_session):
    """Test GET /customers/{id} returns 404 for non-existent customer."""
    from uuid import uuid4
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/customers/{uuid4()}")
        assert response.status_code == 404


@pytest.mark.asyncio
async def test_get_order(override_db_session, crm_db_session):
    """Test GET /orders/{id} returns order."""
    import json
    from uuid import uuid4
    order = CRMOrder(
        id=uuid4(),
        external_id="ORD-001",
        customer_external_id="CUST-001",
        data_json=json.dumps({"total": 100.00, "items": [{"sku": "ABC", "qty": 1}]}),
    )
    crm_db_session.add(order)
    await crm_db_session.commit()
    await crm_db_session.refresh(order)
    order_id = order.id

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/orders/{order_id}")
        assert response.status_code == 200
        data = response.json()
        assert data["external_id"] == "ORD-001"
        assert data["customer_external_id"] == "CUST-001"


@pytest.mark.asyncio
async def test_get_order_not_found(override_db_session):
    """Test GET /orders/{id} returns 404 for non-existent order."""
    from uuid import uuid4
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/orders/{uuid4()}")
        assert response.status_code == 404


@pytest.mark.asyncio
async def test_consumer_creates_crm_order_on_order_created(crm_db_session):
    """Test that consuming OrderCreated event creates CRM order."""
    from uuid import uuid4

    from services.crm_sim.consumers import process_order_created

    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-002",
            customer_external_id="CUST-002",
            data={"total": 200.00, "items": [{"sku": "XYZ", "qty": 2}]},
            idempotency_key="idem-key-1",
        )
    )
    event.event_id = uuid4()

    await process_order_created(crm_db_session, event)

    # Verify CRM order was created
    result = await crm_db_session.execute(
        select(CRMOrder).where(CRMOrder.external_id == "ORD-002")
    )
    order = result.scalar_one_or_none()
    assert order is not None
    assert order.customer_external_id == "CUST-002"
    import json
    data = json.loads(order.data_json)
    assert data["total"] == 200.00


@pytest.mark.asyncio
async def test_consumer_idempotent_on_duplicate_event_id(crm_db_session):
    """Test that duplicate event_id is ignored (idempotent)."""
    from uuid import uuid4

    from services.crm_sim.consumers import process_order_created

    event_id = uuid4()
    event = create_order_created_event(
        OrderCreatedParams(
            external_id="ORD-003",
            customer_external_id="CUST-003",
            data={"total": 300.00},
            idempotency_key="idem-key-2",
        )
    )
    event.event_id = event_id

    # Process first time
    await process_order_created(crm_db_session, event)

    # Process second time with same event_id
    await process_order_created(crm_db_session, event)

    # Should only have one order
    result = await crm_db_session.execute(
        select(CRMOrder).where(CRMOrder.external_id == "ORD-003")
    )
    orders = result.scalars().all()
    assert len(orders) == 1

    # Should have one processed event record
    result = await crm_db_session.execute(
        select(ProcessedEvent).where(ProcessedEvent.event_id == str(event_id))
    )
    processed = result.scalars().all()
    assert len(processed) == 1


@pytest.mark.asyncio
async def test_consumer_creates_crm_customer_on_customer_created(crm_db_session):
    """Test that consuming CustomerCreated event creates CRM customer."""
    from uuid import uuid4

    from services.crm_sim.consumers import process_customer_created

    event = create_customer_created_event(
        CustomerCreatedParams(
            external_id="CUST-004",
            data={"name": "Jane Doe", "email": "jane@example.com"},
            idempotency_key="idem-key-3",
        )
    )
    event.event_id = uuid4()

    await process_customer_created(crm_db_session, event)

    # Verify CRM customer was created
    result = await crm_db_session.execute(
        select(CRMCustomer).where(CRMCustomer.external_id == "CUST-004")
    )
    customer = result.scalar_one_or_none()
    assert customer is not None
    import json
    data = json.loads(customer.data_json)
    assert data["name"] == "Jane Doe"
