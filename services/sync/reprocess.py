"""Reprocess logic for failed sync events."""

import json
import logging
from uuid import UUID
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.sync.models import SyncEvent, SyncDirection
from services.erp_sim.models import Order, OutboxEvent
from services.crm_sim.models import CRMOrder
from shared.events import EventType, create_order_created_event, OrderCreatedParams
from services.erp_sim.outbox import write_outbox_event
from shared.config import get_sync_config

config = get_sync_config()
logger = logging.getLogger(__name__)


async def reprocess_event(db: AsyncSession, source_event_id: str) -> dict:
    """
    Reprocess a failed sync event by republishing to the appropriate queue.
    Updates the sync event status to 'pending' and increments retry_count.
    """
    # Get the failed sync event
    result = await db.execute(
        select(SyncEvent).where(SyncEvent.source_event_id == source_event_id)
    )
    sync_event = result.scalar_one_or_none()

    if sync_event is None:
        raise ValueError(f"Sync event not found for source_event_id: {source_event_id}")

    if sync_event.status != "failed":
        logger.warning(f"Event {source_event_id} is not in failed status (current: {sync_event.status})")

    # Update status to pending and increment retry count
    sync_event.status = "pending"
    sync_event.retry_count += 1
    sync_event.error = None
    await db.commit()
    await db.refresh(sync_event)

    logger.info(f"Marked sync event {source_event_id} for reprocessing (retry #{sync_event.retry_count})")

    # Reconstruct the original event and republish to the appropriate outbox/exchange
    try:
        await _republish_event(db, sync_event)
    except Exception as e:
        logger.error(f"Failed to republish event {source_event_id}: {e}")
        # Mark as failed again
        sync_event.status = "failed"
        sync_event.error = f"Reprocess failed: {str(e)}"
        await db.commit()
        return {"status": "error", "message": str(e)}

    return {"status": "reprocessing", "retry_count": sync_event.retry_count}


async def _republish_event(db: AsyncSession, sync_event: SyncEvent) -> None:
    """Republish the event to the appropriate queue based on direction."""
    event_type = sync_event.event_type
    direction = sync_event.direction

    if event_type != EventType.ORDER_CREATED.value:
        raise NotImplementedError(f"Reprocess not implemented for event type: {event_type}")

    if direction == SyncDirection.ERP_TO_CRM:
        # ERP -> CRM: Get the ERP order and publish to CRM queue via outbox
        # The ERP outbox relay will handle this - no action needed here
        logger.info(f"ERP_TO_CRM reprocess: ERP outbox relay will handle event {sync_event.source_event_id}")

    elif direction == SyncDirection.CRM_TO_ERP:
        # CRM -> ERP: Get the CRM order and create ERP order + outbox
        result = await db.execute(
            select(CRMOrder).where(CRMOrder.external_id == sync_event.source_event_id)
        )
        crm_order = result.scalar_one_or_none()

        if crm_order:
            # Check if Order table exists (ERP tables may not exist in sync DB)
            from sqlalchemy import inspect
            inspector = inspect(db.bind)
            has_order_table = 'orders' in inspector.get_table_names()

            if has_order_table:
                # Create ERP order
                existing = await db.execute(
                    select(Order).where(Order.external_id == crm_order.external_id)
                )
                erp_order = existing.scalar_one_or_none()

                data = json.loads(crm_order.data_json)

                if erp_order:
                    erp_order.customer_external_id = crm_order.customer_external_id
                    erp_order.data_json = crm_order.data_json
                else:
                    erp_order = Order(
                        external_id=crm_order.external_id,
                        customer_external_id=crm_order.customer_external_id,
                        data_json=crm_order.data_json,
                        idempotency_key=f"reprocess-{sync_event.source_event_id}",
                    )
                    db.add(erp_order)

                # Create outbox event for ERP->CRM propagation
                outbox_event = create_order_created_event(
                    OrderCreatedParams(
                        external_id=crm_order.external_id,
                        customer_external_id=crm_order.customer_external_id,
                        data=data,
                        idempotency_key=f"reprocess-{sync_event.source_event_id}",
                    )
                )
                await write_outbox_event(db, outbox_event)

                await db.commit()
                logger.info(f"Reprocessed CRM->ERP order {crm_order.external_id} with outbox event")
            else:
                # ERP tables don't exist in sync DB - log and continue
                logger.info(f"CRM_TO_ERP reprocess: ERP tables not available, skipping ERP order creation for {crm_order.external_id}")
        else:
            logger.warning(f"CRM order not found for reprocess: {sync_event.source_event_id}")