"""Shared test fixtures."""

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from services.crm_sim.models import Base as CRMBase
from services.erp_sim.models import Base as ERPBase


@pytest.fixture(scope="session")
def erp_engine():
    """Create ERP test engine with SQLite in-memory."""
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    return engine


@pytest.fixture(scope="session")
def crm_engine():
    """Create CRM test engine with SQLite in-memory."""
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    return engine


@pytest.fixture
async def erp_session_factory(erp_engine):
    """Create ERP session factory."""
    async with erp_engine.begin() as conn:
        await conn.run_sync(ERPBase.metadata.create_all)
    return async_sessionmaker(erp_engine, class_=AsyncSession, expire_on_commit=False)


@pytest.fixture
async def crm_session_factory(crm_engine):
    """Create CRM session factory."""
    async with crm_engine.begin() as conn:
        await conn.run_sync(CRMBase.metadata.create_all)
    return async_sessionmaker(crm_engine, class_=AsyncSession, expire_on_commit=False)


@pytest.fixture
async def db_session(erp_session_factory):
    """Provide a database session for ERP tests."""
    async with erp_session_factory() as session:
        yield session


@pytest.fixture
async def crm_db_session(crm_session_factory):
    """Provide a database session for CRM tests."""
    async with crm_session_factory() as session:
        yield session
