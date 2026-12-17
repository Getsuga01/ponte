"""CRM Simulator routes."""

import json
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.crm_sim.models import CRMCustomer, CRMOrder

router = APIRouter()


async def get_db() -> AsyncSession:
    """Get database session from app state. Override in tests."""
    from services.crm_sim.main import session_factory

    if session_factory is None:
        raise RuntimeError("Database session factory not initialized")
    async with session_factory() as session:
        yield session


DbSession = Annotated[AsyncSession, Depends(get_db)]


@router.get("/customers/{customer_id}", status_code=status.HTTP_200_OK)
async def get_customer(
    customer_id: str,
    db: DbSession,
):
    """Get a customer by ID."""
    result = await db.execute(
        select(CRMCustomer).where(CRMCustomer.id == customer_id)
    )
    customer = result.scalar_one_or_none()
    if customer is None:
        raise HTTPException(status_code=404, detail="Customer not found")

    return {
        "id": str(customer.id),
        "external_id": customer.external_id,
        "data": json.loads(customer.data_json),
        "created_at": customer.created_at.isoformat() if customer.created_at else None,
        "updated_at": customer.updated_at.isoformat() if customer.updated_at else None,
    }


@router.get("/orders/{order_id}", status_code=status.HTTP_200_OK)
async def get_order(
    order_id: str,
    db: DbSession,
):
    """Get an order by ID."""
    result = await db.execute(
        select(CRMOrder).where(CRMOrder.id == order_id)
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")

    return {
        "id": str(order.id),
        "external_id": order.external_id,
        "customer_external_id": order.customer_external_id,
        "data": json.loads(order.data_json),
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "updated_at": order.updated_at.isoformat() if order.updated_at else None,
    }
