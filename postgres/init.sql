-- inventory_levels: real-time inventory from Shopify webhooks
-- Column naming aligned with warehouse.stocks_new in production DB
CREATE TABLE IF NOT EXISTS inventory_levels (
    inventory_item_id       VARCHAR NOT NULL,     -- Shopify inventory_item_id (= unique_inventory_id in stocks_new)
    warehouse_location_id   VARCHAR NOT NULL,     -- Shopify location_id (= warehouse_location_id in stocks_new)
    variant_id              VARCHAR,              -- internal product hash (= variant_id in stocks_new, nullable until resolved)
    warehouse_name          VARCHAR,              -- human-readable name (= warehouse_name in stocks_new)
    available               INTEGER,              -- Shopify available qty (maps to stockcurrent in stocks_new)
    updated_at              TIMESTAMPTZ NOT NULL,  -- from Shopify webhook payload
    synced_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),  -- when our pipeline processed it
    PRIMARY KEY (inventory_item_id, warehouse_location_id)
);

CREATE INDEX idx_inventory_levels_updated_at
    ON inventory_levels (updated_at DESC);

-- Optional: seed warehouse reference data (from warehouse.warehouses in prod)
CREATE TABLE IF NOT EXISTS warehouses (
    warehouse_location_id   VARCHAR PRIMARY KEY,
    warehouse_name          VARCHAR NOT NULL
);

INSERT INTO warehouses (warehouse_location_id, warehouse_name) VALUES
    ('77081805065', 'Hive - BER3'),
    ('36021207119', 'MagicHolz / Lars Leenen')
ON CONFLICT DO NOTHING;
