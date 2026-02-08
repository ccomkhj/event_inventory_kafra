import hmac
import hashlib
import base64
import json
import random
from datetime import datetime, timezone


# Realistic sample data from warehouse.stocks_new (magicholz production)
SAMPLE_ITEMS = [
    {"inventory_item_id": "34469780062287", "variant_id": "71fd81f8edd1a98a", "name": "Product A"},
    {"inventory_item_id": "54613663580425", "variant_id": "063c07c8fc68d1f5", "name": "Product B"},
    {"inventory_item_id": "54472965226761", "variant_id": "4ae423d64bcea195", "name": "Product C"},
    {"inventory_item_id": "46328007557385", "variant_id": "17aa6a8b9f5d1ad4", "name": "Product D"},
    {"inventory_item_id": "54744048009481", "variant_id": "b0cffebd667352a7", "name": "Product E"},
]

SAMPLE_LOCATIONS = [
    {"location_id": "77081805065", "warehouse_name": "Hive - BER3"},
    {"location_id": "36021207119", "warehouse_name": "MagicHolz / Lars Leenen"},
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
