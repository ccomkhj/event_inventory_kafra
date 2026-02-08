import base64
import hashlib
import hmac
import json
import random
from datetime import datetime, timezone

# Sample data for local development (not from any real store)
SAMPLE_ITEMS = [
    {"inventory_item_id": "60000000000001", "variant_id": "sample-var-01", "name": "Product A"},
    {"inventory_item_id": "60000000000002", "variant_id": "sample-var-02", "name": "Product B"},
    {"inventory_item_id": "60000000000003", "variant_id": "sample-var-03", "name": "Product C"},
    {"inventory_item_id": "60000000000004", "variant_id": "sample-var-04", "name": "Product D"},
    {"inventory_item_id": "60000000000005", "variant_id": "sample-var-05", "name": "Product E"},
]

SAMPLE_LOCATIONS = [
    {"location_id": "70000000000001", "warehouse_name": "Warehouse Alpha"},
    {"location_id": "70000000000002", "warehouse_name": "Warehouse Beta"},
]


def generate_payload() -> dict:
    """Generate a realistic Shopify inventory_levels/update webhook payload."""
    item = random.choice(SAMPLE_ITEMS)
    location = random.choice(SAMPLE_LOCATIONS)
    available = random.randint(0, 500)

    return {
        "inventory_item_id": int(item["inventory_item_id"]),
        "location_id": int(location["location_id"]),
        "available": available,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "admin_graphql_api_id": (
            f"gid://shopify/InventoryLevel/{location['location_id']}"
            f"?inventory_item_id={item['inventory_item_id']}"
        ),
    }


def sign_payload(body: bytes, secret: str) -> str:
    """Compute Shopify-style HMAC-SHA256 signature."""
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")
