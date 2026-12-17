"""Sync Service routes - Dashboard and Reprocess endpoints."""

import os
from typing import Annotated
from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from jinja2 import Environment, FileSystemLoader, select_autoescape
from sqlalchemy import select, desc
from sqlalchemy.ext.asyncio import AsyncSession

from services.sync.models import SyncEvent, SyncDirection
from services.sync.reprocess import reprocess_event

router = APIRouter()

# Templates - use absolute path with custom Jinja2 environment (cache disabled, async disabled)
template_dir = os.path.join(os.path.dirname(__file__), "templates")
jinja_env = Environment(
    loader=FileSystemLoader(template_dir),
    autoescape=select_autoescape(['html', 'xml']),
    cache_size=0,  # Disable cache to avoid "unhashable type: dict" error
    enable_async=False,
)
templates = Jinja2Templates(env=jinja_env)


async def get_db() -> AsyncSession:
    """Get database session from app state."""
    from services.sync.main import session_factory

    if session_factory is None:
        raise RuntimeError("Database session factory not initialized")
    async with session_factory() as session:
        yield session


DbSession = Annotated[AsyncSession, Depends(get_db)]


@router.get("/dashboard", response_class=HTMLResponse)
async def dashboard(request: Request, db: DbSession):
    """Dashboard showing failed sync events with reprocess buttons."""
    # Get failed sync events
    result = await db.execute(
        select(SyncEvent)
        .where(SyncEvent.status == "failed")
        .order_by(desc(SyncEvent.created_at))
        .limit(100)
    )
    failed_events = result.scalars().all()

    # Get stats
    total_result = await db.execute(select(SyncEvent))
    total_events = len(total_result.scalars().all())

    failed_result = await db.execute(select(SyncEvent).where(SyncEvent.status == "failed"))
    failed_count = len(failed_result.scalars().all())

    success_result = await db.execute(select(SyncEvent).where(SyncEvent.status == "success"))
    success_count = len(success_result.scalars().all())

    pending_result = await db.execute(select(SyncEvent).where(SyncEvent.status == "pending"))
    pending_count = len(pending_result.scalars().all())

    # Manually render template to avoid TemplateResponse issues with custom env
    template = jinja_env.get_template("dashboard.html")
    # Use synchronous render to avoid event loop issues
    html_content = template.render(
        request=request,
        failed_events=failed_events,
        total_events=total_events,
        failed_count=failed_count,
        success_count=success_count,
        pending_count=pending_count,
    )
    return HTMLResponse(content=html_content)


@router.post("/reprocess/{event_id}", status_code=status.HTTP_200_OK)
async def reprocess_endpoint(event_id: str, db: DbSession):
    """Reprocess a failed sync event."""
    result = await reprocess_event(db, event_id)
    return result


@router.get("/api/sync-events")
async def list_sync_events(
    db: DbSession,
    status_filter: str | None = None,
    direction: str | None = None,
    limit: int = 50,
):
    """API endpoint to list sync events with filters."""
    query = select(SyncEvent).order_by(desc(SyncEvent.created_at)).limit(limit)

    if status_filter:
        query = query.where(SyncEvent.status == status_filter)

    if direction:
        query = query.where(SyncEvent.direction == SyncDirection(direction))

    result = await db.execute(query)
    events = result.scalars().all()

    return [
        {
            "id": str(e.id),
            "source_event_id": e.source_event_id,
            "event_type": e.event_type,
            "direction": e.direction.value,
            "status": e.status,
            "error": e.error,
            "retry_count": e.retry_count,
            "created_at": e.created_at.isoformat() if e.created_at else None,
            "updated_at": e.updated_at.isoformat() if e.updated_at else None,
        }
        for e in events
    ]