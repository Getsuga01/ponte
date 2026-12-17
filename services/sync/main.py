"""Sync Service main application."""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from services.sync.models import Base
from services.sync.routes import router
from services.sync.consumers import SyncEventConsumer, create_sync_consumer
from shared.config import get_sync_config

config = get_sync_config()

# Configure logging
logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)

# Global engines
erp_engine: AsyncEngine | None = None
crm_engine: AsyncEngine | None = None
session_factory: async_sessionmaker[AsyncSession] | None = None
consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Any:
    """Application lifespan handler."""
    global erp_engine, crm_engine, session_factory, consumer_task
    logger.info("Starting Sync Service...")
    erp_engine = create_async_engine(
        config.erp_database_url,
        poolclass=NullPool,
        echo=False,
    )
    crm_engine = create_async_engine(
        config.database_url,
        poolclass=NullPool,
        echo=False,
    )
    session_factory = async_sessionmaker(
        crm_engine, class_=AsyncSession, expire_on_commit=False
    )

    # Initialize database tables
    async with crm_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Start sync consumer
    async with create_sync_consumer(session_factory, config.rabbitmq_url) as consumer:
        consumer_task = asyncio.create_task(consumer.start_consuming())
        try:
            logger.info("Sync Service started")
            yield
        finally:
            if consumer_task:
                consumer_task.cancel()
                try:
                    await consumer_task
                except asyncio.CancelledError:
                    pass

    logger.info("Shutting down Sync Service...")
    await erp_engine.dispose()
    await crm_engine.dispose()
    logger.info("Sync Service stopped")


app = FastAPI(
    title="Sync Service",
    description="Bidirectional sync service with dashboard",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "sync"}


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {"service": "sync", "version": "0.1.0"}