import logging
from datetime import datetime

logger = logging.getLogger(__name__)

UPSERT_SQL = """
INSERT INTO inventory_levels
    (inventory_item_id, warehouse_location_id, available, updated_at, synced_at)
VALUES
    (%(inventory_item_id)s, %(warehouse_location_id)s, %(available)s, %(updated_at)s, NOW())
ON CONFLICT (inventory_item_id, warehouse_location_id) DO UPDATE SET
    available  = EXCLUDED.available,
    updated_at = EXCLUDED.updated_at,
    synced_at  = NOW()
WHERE inventory_levels.updated_at < EXCLUDED.updated_at;
"""


class InventoryRepository:
    def __init__(self, conn):
        self._conn = conn

    def upsert(
        self,
        inventory_item_id: str,
        warehouse_location_id: str,
        available: int | None,
        updated_at: datetime,
    ) -> None:
        params = {
            "inventory_item_id": inventory_item_id,
            "warehouse_location_id": warehouse_location_id,
            "available": available,
            "updated_at": updated_at,
        }
        with self._conn.cursor() as cur:
            cur.execute(UPSERT_SQL, params)
        self._conn.commit()
        logger.info("Upserted inventory: item=%s loc=%s avail=%s",
                     inventory_item_id, warehouse_location_id, available)
