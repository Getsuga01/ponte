"""CRM Simulator main application."""

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from services.crm_sim.models import Base
from shared.config import get_crm_config

config = get_crm_config()

# Configure logging
logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)

# Global engine
engine: AsyncEngine | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Any:
    """Application lifespan handler."""
    global engine
    logger.info("Starting CRM Simulator...")
    engine = create_async_engine(
        config.database_url,
        poolclass=NullPool,
        echo=False,
    )
    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("CRM Simulator started")
    yield
    logger.info("Shutting down CRM Simulator...")
    await engine.dispose()
    logger.info("CRM Simulator stopped")


app = FastAPI(
    title="CRM Simulator",
    description="Simulated CRM with idempotent event consumers",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "crm-sim"}


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {"service": "crm-sim", "version": "0.1.0"}
