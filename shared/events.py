"""Shared event models for Ponte ERP-CRM Integration."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class EventType(StrEnum):
    """Event types for ERP-CRM synchronization."""

    ORDER_CREATED = "order.created"
    ORDER_UPDATED = "order.updated"
    ORDER_DELETED = "order.deleted"
    CUSTOMER_CREATED = "customer.created"
    CUSTOMER_UPDATED = "customer.updated"
    CUSTOMER_DELETED = "customer.deleted"


class EventBase(BaseModel):
    """Base event model with common fields."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    event_type: EventType
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    trace_id: str | None = None
    span_id: str | None = None


class OrderPayload(BaseModel):
    """Order payload for events."""

    model_config = ConfigDict(extra="forbid")

    external_id: str
    customer_external_id: str
    data: dict[str, Any]
    idempotency_key: str


class CustomerPayload(BaseModel):
    """Customer payload for events."""

    model_config = ConfigDict(extra="forbid")

    external_id: str
    data: dict[str, Any]
    idempotency_key: str


class OrderCreated(EventBase):
    """Order created event."""

    event_type: Literal[EventType.ORDER_CREATED] = EventType.ORDER_CREATED
    payload: OrderPayload


class OrderUpdated(EventBase):
    """Order updated event."""

    event_type: Literal[EventType.ORDER_UPDATED] = EventType.ORDER_UPDATED
    payload: OrderPayload


class OrderDeleted(EventBase):
    """Order deleted event."""

    event_type: Literal[EventType.ORDER_DELETED] = EventType.ORDER_DELETED
    payload: OrderPayload


class CustomerCreated(EventBase):
    """Customer created event."""

    event_type: Literal[EventType.CUSTOMER_CREATED] = EventType.CUSTOMER_CREATED
    payload: CustomerPayload


class CustomerUpdated(EventBase):
    """Customer updated event."""

    event_type: Literal[EventType.CUSTOMER_UPDATED] = EventType.CUSTOMER_UPDATED
    payload: CustomerPayload


class CustomerDeleted(EventBase):
    """Customer deleted event."""

    event_type: Literal[EventType.CUSTOMER_DELETED] = EventType.CUSTOMER_DELETED
    payload: CustomerPayload


# Union of all event types
Event = (
    OrderCreated
    | OrderUpdated
    | OrderDeleted
    | CustomerCreated
    | CustomerUpdated
    | CustomerDeleted
)


class SyncResult(BaseModel):
    """Result of a sync operation."""

    model_config = ConfigDict(extra="forbid")

    success: bool
    event_id: UUID
    event_type: EventType
    message: str | None = None
    retry_count: int = 0
    error: str | None = None


class OutboxEventModel(BaseModel):
    """Outbox event model for database storage."""

    model_config = ConfigDict(extra="forbid")

    id: UUID = Field(default_factory=uuid4)
    event_type: str
    payload_json: str
    created_at: datetime = Field(default_factory=datetime.utcnow)
    published_at: datetime | None = None
    retry_count: int = 0
    last_error: str | None = None


@dataclass(slots=True)
class OrderCreatedParams:
    """Parameters for creating an OrderCreated event."""

    external_id: str
    customer_external_id: str
    data: dict[str, Any]
    idempotency_key: str
    trace_id: str | None = None
    span_id: str | None = None


@dataclass(slots=True)
class CustomerCreatedParams:
    """Parameters for creating a CustomerCreated event."""

    external_id: str
    data: dict[str, Any]
    idempotency_key: str
    trace_id: str | None = None
    span_id: str | None = None


def create_order_created_event(params: OrderCreatedParams) -> OrderCreated:
    """Factory function to create OrderCreated event."""
    return OrderCreated(
        event_type=EventType.ORDER_CREATED,
        payload=OrderPayload(
            external_id=params.external_id,
            customer_external_id=params.customer_external_id,
            data=params.data,
            idempotency_key=params.idempotency_key,
        ),
        trace_id=params.trace_id,
        span_id=params.span_id,
    )


def create_customer_created_event(params: CustomerCreatedParams) -> CustomerCreated:
    """Factory function to create CustomerCreated event."""
    return CustomerCreated(
        event_type=EventType.CUSTOMER_CREATED,
        payload=CustomerPayload(
            external_id=params.external_id,
            data=params.data,
            idempotency_key=params.idempotency_key,
        ),
        trace_id=params.trace_id,
        span_id=params.span_id,
    )
