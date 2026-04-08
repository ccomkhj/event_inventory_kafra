import json
import logging
import time

import requests
from app.config import settings
from app.generator import generate_payload, sign_payload

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def send_webhook(payload: dict) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "X-Shopify-Hmac-Sha256": sign_payload(body, settings.shopify_webhook_secret),
        "X-Shopify-Topic": "inventory_levels/update",
        "X-Shopify-Shop-Domain": "mock-shop.myshopify.com",
        "X-Shopify-API-Version": "2024-07",
    }

    try:
        resp = requests.post(settings.mock_shopify_target_url, data=body, headers=headers, timeout=5)
        logger.info(
            "Sent webhook: item=%s loc=%s avail=%s -> %s %s",
            payload["inventory_item_id"],
            payload["location_id"],
            payload["available"],
            resp.status_code,
            resp.json(),
        )
    except requests.RequestException as e:
        logger.error("Failed to send webhook: %s", e)


def main():
    logger.info(
        "Mock Shopify started: target=%s interval=%ds",
        settings.mock_shopify_target_url,
        settings.mock_shopify_interval_seconds,
    )

    # Initial delay to let FastAPI start up
    time.sleep(3)

    while True:
        payload = generate_payload()
        send_webhook(payload)
        time.sleep(settings.mock_shopify_interval_seconds)


if __name__ == "__main__":
    main()
