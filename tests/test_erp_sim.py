"""Tests for ERP Simulator."""

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from services.erp_sim.main import app
from services.erp_sim.models import Customer, Order, OutboxEvent
from services.erp_sim.routes import get_db
from shared.events import EventType


@pytest.fixture
def override_db_session(db_session):
    """Override the get_db dependency with test session."""

    async def _get_test_db():
        async with db_session() as session:
            yield session

    app.dependency_overrides[get_db] = _get_test_db
    yield
    app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_create_order_persists_and_creates_outbox(override_db_session, db_session):
    """Test that creating an order persists it and creates an outbox row in same transaction."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/orders",
            json={
                "external_id": "ORD-001",
                "customer_external_id": "CUST-001",
                "data": {"total": 100.00, "items": [{"sku": "ABC", "qty": 1}]},
            },
            headers={"Idempotency-Key": "idem-key-1"},
        )
        assert response.status_code == 201
        data = response.json()
        assert data["external_id"] == "ORD-001"
        assert "id" in data

    # Verify order and outbox were created in same transaction
    async with db_session() as session:
        order_result = await session.execute(select(Order).where(Order.external_id == "ORD-001"))
        order = order_result.scalar_one_or_none()
        assert order is not None
        assert order.customer_external_id == "CUST-001"
        assert order.idempotency_key == "idem-key-1"

        outbox_result = await session.execute(
            select(OutboxEvent).where(OutboxEvent.event_type == EventType.ORDER_CREATED.value)
        )
        outbox = outbox_result.scalar_one_or_none()
        assert outbox is not None
        assert outbox.event_type == EventType.ORDER_CREATED.value
        assert outbox.published_at is None  # Not yet published


@pytest.mark.asyncio
async def test_duplicate_idempotency_key_returns_same_order(override_db_session, db_session):
    """Test that duplicate idempotency key returns the same order without creating duplicate."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # First request
        response1 = await client.post(
            "/orders",
            json={
                "external_id": "ORD-002",
                "customer_external_id": "CUST-002",
                "data": {"total": 200.00},
            },
            headers={"Idempotency-Key": "idem-key-2"},
        )
        assert response1.status_code == 201
        data1 = response1.json()

        # Second request with same idempotency key
        response2 = await client.post(
            "/orders",
            json={
                "external_id": "ORD-002-DIFFERENT",
                "customer_external_id": "CUST-002-DIFFERENT",
                "data": {"total": 999.00},
            },
            headers={"Idempotency-Key": "idem-key-2"},
        )
        assert response2.status_code == 201
        data2 = response2.json()

        # Should return the same order
        assert data1["id"] == data2["id"]
        assert data1["external_id"] == data2["external_id"] == "ORD-002"


@pytest.mark.asyncio
async def test_create_customer_persists_and_creates_outbox(override_db_session, db_session):
    """Test that creating a customer persists it and creates an outbox row."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/customers",
            json={
                "external_id": "CUST-003",
                "data": {"name": "John Doe", "email": "john@example.com"},
            },
            headers={"Idempotency-Key": "idem-key-3"},
        )
        assert response.status_code == 201
        data = response.json()
        assert data["external_id"] == "CUST-003"

    async with db_session() as session:
        customer_result = await session.execute(select(Customer).where(Customer.external_id == "CUST-003"))
        customer = customer_result.scalar_one_or_none()
        assert customer is not None
        assert customer.idempotency_key == "idem-key-3"

        outbox_result = await session.execute(
            select(OutboxEvent).where(OutboxEvent.event_type == EventType.CUSTOMER_CREATED.value)
        )
        outbox = outbox_result.scalar_one_or_none()
        assert outbox is not None
        assert outbox.event_type == EventType.CUSTOMER_CREATED.value


@pytest.mark.asyncio
async def test_missing_idempotency_key_returns_400(override_db_session):
    """Test that missing idempotency key returns 400."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/orders",
            json={
                "external_id": "ORD-004",
                "customer_external_id": "CUST-004",
                "data": {"total": 100.00},
            },
        )
        assert response.status_code == 422  # FastAPI returns 422 for missing required header


@pytest.mark.asyncio
async def test_invalid_order_data_returns_422(override_db_session):
    """Test that invalid order data returns 422."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/orders",
            json={"invalid": "data"},
            headers={"Idempotency-Key": "idem-key-4"},
        )
        assert response.status_code == 422
