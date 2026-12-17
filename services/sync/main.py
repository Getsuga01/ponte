"""Sync Service main application."""

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from shared.config import get_sync_config

config = get_sync_config()

# Configure logging
logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)

# Global engines
erp_engine: AsyncEngine | None = None
crm_engine: AsyncEngine | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Any:
    """Application lifespan handler."""
    global erp_engine, crm_engine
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
    logger.info("Sync Service started")
    yield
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


@app.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "sync"}


@app.get("/")
async def root() -> dict[str, str]:
    """Root endpoint."""
    return {"service": "sync", "version": "0.1.0"}
