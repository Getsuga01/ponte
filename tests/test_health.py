"""Health check tests for all services."""

import pytest
from httpx import ASGITransport, AsyncClient

from services.crm_sim.main import app as crm_app
from services.erp_sim.main import app as erp_app
from services.sync.main import app as sync_app


@pytest.mark.asyncio
async def test_erp_health() -> None:
    """Test ERP simulator health endpoint."""
    async with AsyncClient(transport=ASGITransport(app=erp_app), base_url="http://test") as client:
        response = await client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "erp-sim"


@pytest.mark.asyncio
async def test_crm_health() -> None:
    """Test CRM simulator health endpoint."""
    async with AsyncClient(transport=ASGITransport(app=crm_app), base_url="http://test") as client:
        response = await client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "crm-sim"


@pytest.mark.asyncio
async def test_sync_health() -> None:
    """Test sync service health endpoint."""
    async with AsyncClient(transport=ASGITransport(app=sync_app), base_url="http://test") as client:
        response = await client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "sync"
