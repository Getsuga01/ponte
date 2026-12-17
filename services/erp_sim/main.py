"""ERP Simulator main application."""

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

from services.erp_sim.models import Base
from services.erp_sim.outbox_relay import OutboxRelay, create_relay
from services.erp_sim.routes import router
from shared.config import get_erp_config

config = get_erp_config()

# Configure logging
logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)

# Global engine
engine: AsyncEngine | None = None
session_factory: async_sessionmaker[AsyncSession] | None = None
outbox_relay: OutboxRelay | None = None
relay_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Any:
    """Application lifespan handler."""
    global engine, session_factory, outbox_relay, relay_task
    logger.info("Starting ERP Simulator...")
    engine = create_async_engine(
        config.database_url,
        poolclass=NullPool,
        echo=False,
    )
    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Start outbox relay
    outbox_relay = await create_relay(session_factory, config.rabbitmq_url)
    relay_task = asyncio.create_task(_run_relay_loop(outbox_relay))

    logger.info("ERP Simulator started")
    yield
    logger.info("Shutting down ERP Simulator...")
    if relay_task:
        relay_task.cancel()
        try:
            await relay_task
        except asyncio.CancelledError:
            pass
    if outbox_relay:
        await outbox_relay.close()
    await engine.dispose()
    logger.info("ERP Simulator stopped")


async def _run_relay_loop(relay: OutboxRelay) -> None:
    """Background task to run the outbox relay periodically."""
    while True:
        try:
            await relay.process_batch()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Outbox relay error: {e}")
        await asyncio.sleep(1)  # Poll every second


app = FastAPI(
    title="ERP Simulator",
    description="Simulated ERP with outbox pattern for event-driven sync",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "erp-sim"}


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {"service": "erp-sim", "version": "0.1.0"}
