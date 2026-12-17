"""Shared test fixtures."""

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from services.crm_sim.models import Base as CRMBase
from services.erp_sim.models import Base as ERPBase
from services.sync.models import Base as SyncBase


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


@pytest.fixture
async def erp_db_session(erp_session_factory):
    """Provide a database session for ERP tests."""
    async with erp_session_factory() as session:
        yield session


@pytest.fixture
async def sync_db_session(crm_session_factory, crm_engine, erp_engine):
    """Provide a database session for Sync tests (uses CRM database with ERP tables)."""
    # Create all tables in the sync database (CRM + Sync + ERP tables)
    async with crm_engine.begin() as conn:
        await conn.run_sync(CRMBase.metadata.create_all)
        await conn.run_sync(SyncBase.metadata.create_all)
        await conn.run_sync(ERPBase.metadata.create_all)
    async with crm_session_factory() as session:
        yield session


@pytest.fixture(autouse=True)
async def clean_sync_tables(sync_db_session):
    """Clean sync tables before each test to ensure isolation."""
    from sqlalchemy import delete
    from services.sync.models import SyncEvent
    from services.crm_sim.models import CRMOrder, CRMCustomer, ProcessedEvent
    from services.erp_sim.models import Order, Customer, OutboxEvent
    
    # sync_db_session is already a session, not a factory
    await sync_db_session.execute(delete(SyncEvent))
    await sync_db_session.execute(delete(CRMOrder))
    await sync_db_session.execute(delete(CRMCustomer))
    await sync_db_session.execute(delete(ProcessedEvent))
    await sync_db_session.execute(delete(Order))
    await sync_db_session.execute(delete(Customer))
    await sync_db_session.execute(delete(OutboxEvent))
    await sync_db_session.commit()
    yield
