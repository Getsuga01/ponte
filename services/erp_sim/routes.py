"""ERP Simulator routes."""

import json
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.erp_sim.models import Customer, Order
from services.erp_sim.outbox import write_outbox_event
from shared.events import (
    CustomerCreatedParams,
    OrderCreatedParams,
    create_customer_created_event,
    create_order_created_event,
)

router = APIRouter()


async def get_db() -> AsyncSession:
    """Get database session from app state. Override in tests."""
    from services.erp_sim.main import session_factory

    if session_factory is None:
        raise RuntimeError("Database session factory not initialized")
    async with session_factory() as session:
        yield session


DbSession = Annotated[AsyncSession, Depends(get_db)]


@router.post("/orders", status_code=status.HTTP_201_CREATED)
async def create_order(
    request: Request,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    db: DbSession,
):
    """Create an order with idempotency."""
    body = await request.json()

    # Validate required fields
    external_id = body.get("external_id")
    customer_external_id = body.get("customer_external_id")
    data = body.get("data", {})

    if not external_id or not customer_external_id:
        raise HTTPException(status_code=422, detail="external_id and customer_external_id are required")

    # Check for existing order with same idempotency key
    existing = await db.execute(
        select(Order).where(Order.idempotency_key == idempotency_key)
    )
    existing_order = existing.scalar_one_or_none()
    if existing_order:
        return {
            "id": str(existing_order.id),
            "external_id": existing_order.external_id,
            "customer_external_id": existing_order.customer_external_id,
            "data": json.loads(existing_order.data_json),
        }

    # Create order
    order = Order(
        external_id=external_id,
        customer_external_id=customer_external_id,
        data_json=json.dumps(data),
        idempotency_key=idempotency_key,
    )
    db.add(order)

    # Write outbox event in same transaction
    event = create_order_created_event(
        OrderCreatedParams(
            external_id=external_id,
            customer_external_id=customer_external_id,
            data=data,
            idempotency_key=idempotency_key,
        )
    )
    await write_outbox_event(db, event)

    await db.commit()
    await db.refresh(order)

    return {
        "id": str(order.id),
        "external_id": order.external_id,
        "customer_external_id": order.customer_external_id,
        "data": json.loads(order.data_json),
    }


@router.post("/customers", status_code=status.HTTP_201_CREATED)
async def create_customer(
    request: Request,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    db: DbSession,
):
    """Create a customer with idempotency."""
    body = await request.json()

    external_id = body.get("external_id")
    data = body.get("data", {})

    if not external_id:
        raise HTTPException(status_code=422, detail="external_id is required")

    # Check for existing customer with same idempotency key
    existing = await db.execute(
        select(Customer).where(Customer.idempotency_key == idempotency_key)
    )
    existing_customer = existing.scalar_one_or_none()
    if existing_customer:
        return {
            "id": str(existing_customer.id),
            "external_id": existing_customer.external_id,
            "data": json.loads(existing_customer.data_json),
        }

    # Create customer
    customer = Customer(
        external_id=external_id,
        data_json=json.dumps(data),
        idempotency_key=idempotency_key,
    )
    db.add(customer)

    # Write outbox event in same transaction
    event = create_customer_created_event(
        CustomerCreatedParams(
            external_id=external_id,
            data=data,
            idempotency_key=idempotency_key,
        )
    )
    await write_outbox_event(db, event)

    await db.commit()
    await db.refresh(customer)

    return {
        "id": str(customer.id),
        "external_id": customer.external_id,
        "data": json.loads(customer.data_json),
    }
