"""ERP Simulator main application."""

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from services.erp_sim.models import Base
from shared.config import get_erp_config

config = get_erp_config()

# Configure logging
logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)

# Global engine
engine: AsyncEngine | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Any:
    """Application lifespan handler."""
    global engine
    logger.info("Starting ERP Simulator...")
    engine = create_async_engine(
        config.database_url,
        poolclass=NullPool,
        echo=False,
    )
    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("ERP Simulator started")
    yield
    logger.info("Shutting down ERP Simulator...")
    await engine.dispose()
    logger.info("ERP Simulator stopped")


app = FastAPI(
    title="ERP Simulator",
    description="Simulated ERP with outbox pattern for event-driven sync",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "erp-sim"}


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {"service": "erp-sim", "version": "0.1.0"}
