-- inventory_levels: real-time inventory from Shopify webhooks
-- Column naming compatible with typical warehouse inventory schemas (e.g. warehouse.stocks_new)
CREATE TABLE IF NOT EXISTS inventory_levels (
    inventory_item_id       VARCHAR NOT NULL,     -- Shopify inventory_item_id
    warehouse_location_id   VARCHAR NOT NULL,     -- Shopify location_id
    variant_id              VARCHAR,              -- internal product hash (nullable until resolved)
    warehouse_name          VARCHAR,              -- human-readable name
    available               INTEGER,              -- Shopify available qty
    updated_at              TIMESTAMPTZ NOT NULL,  -- from Shopify webhook payload
    synced_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),  -- when our pipeline processed it
    PRIMARY KEY (inventory_item_id, warehouse_location_id)
);

CREATE INDEX idx_inventory_levels_updated_at
    ON inventory_levels (updated_at DESC);

-- Sample warehouse reference data for local development
CREATE TABLE IF NOT EXISTS warehouses (
    warehouse_location_id   VARCHAR PRIMARY KEY,
    warehouse_name          VARCHAR NOT NULL
);

INSERT INTO warehouses (warehouse_location_id, warehouse_name) VALUES
    ('70000000000001', 'Warehouse Alpha'),
    ('70000000000002', 'Warehouse Beta')
ON CONFLICT DO NOTHING;
