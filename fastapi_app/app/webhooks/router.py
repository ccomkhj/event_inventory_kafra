import json
import logging

from app.config import settings
from app.webhooks.schemas import InventoryLevelUpdate
from app.webhooks.verification import verify_shopify_hmac
from fastapi import APIRouter, HTTPException, Request

logger = logging.getLogger(__name__)

router = APIRouter()


@router.post("/webhooks/inventory")
async def receive_inventory_webhook(request: Request):
    # 1. Read raw body (must be before any JSON parsing)
    body = await request.body()

    # 2. Verify HMAC
    hmac_header = request.headers.get("x-shopify-hmac-sha256")
    if not hmac_header:
        raise HTTPException(status_code=401, detail="Missing HMAC header")

    if not verify_shopify_hmac(body, hmac_header, settings.shopify_webhook_secret):
        raise HTTPException(status_code=401, detail="Invalid HMAC signature")

    # 3. Validate payload
    try:
        payload = InventoryLevelUpdate(**json.loads(body))
    except Exception as e:
        raise HTTPException(status_code=422, detail=f"Invalid payload: {e}")

    # 4. Publish to Kafka
    producer = request.app.state.producer
    if producer:
        producer.send(payload.model_dump())
    else:
        logger.warning("No Kafka producer available, skipping publish")

    logger.info(
        "Received inventory update: item=%s loc=%s avail=%s",
        payload.inventory_item_id,
        payload.location_id,
        payload.available,
    )

    return {"status": "accepted"}
