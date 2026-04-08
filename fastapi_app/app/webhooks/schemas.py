from datetime import datetime
from typing import Optional

from pydantic import BaseModel


class InventoryLevelUpdate(BaseModel):
    """Shopify inventory_levels/update webhook payload.

    Field mapping to typical warehouse inventory schema:
        inventory_item_id -> unique_inventory_id
        location_id       -> warehouse_location_id
        available         -> stockcurrent
    """

    inventory_item_id: int
    location_id: int
    available: Optional[int] = None
    updated_at: datetime
    admin_graphql_api_id: Optional[str] = None
