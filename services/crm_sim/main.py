"""CRM Simulator main application."""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from services.crm_sim.consumers import CRMEventConsumer, create_consumer
from services.crm_sim.models import Base
from services.crm_sim.routes import router
from shared.config import get_crm_config

config = get_crm_config()

# Configure logging
logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)

# Global engine
engine: AsyncEngine | None = None
session_factory: async_sessionmaker[AsyncSession] | None = None
consumer_task: asyncio.Task | None = None
consumer: CRMEventConsumer | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Any:
    """Application lifespan handler."""
    global engine, session_factory, consumer_task
    logger.info("Starting CRM Simulator...")
    engine = create_async_engine(
        config.database_url,
        poolclass=NullPool,
        echo=False,
    )
    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Start event consumer
    async with create_consumer(session_factory, config.rabbitmq_url) as consumer_instance:
        consumer = consumer_instance
        consumer_task = asyncio.create_task(consumer.start_consuming())
        try:
            logger.info("CRM Simulator started")
            yield
        finally:
            if consumer_task:
                consumer_task.cancel()
                try:
                    await consumer_task
                except asyncio.CancelledError:
                    pass

    logger.info("Shutting down CRM Simulator...")
    await engine.dispose()
    logger.info("CRM Simulator stopped")


app = FastAPI(
    title="CRM Simulator",
    description="Simulated CRM with idempotent event consumers",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "crm-sim"}


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {"service": "crm-sim", "version": "0.1.0"}
