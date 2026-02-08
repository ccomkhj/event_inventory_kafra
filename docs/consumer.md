# Kafka Consumer Service

> **[Back to README](../README.md)** | Related: [Kafka](./kafka.md) | [FastAPI App (producer)](./fastapi-app.md)

The consumer service subscribes to the `shopify.inventory.update` Kafka topic, processes each inventory event, and writes it to PostgreSQL using an idempotent UPSERT. It is a standalone Python process that runs independently of the FastAPI app and scales separately.

## How It Works

```mermaid
flowchart TD
    K[(Kafka Topic<br/>shopify.inventory.update)] -->|poll| LOOP

    subgraph "Consumer Service"
        LOOP[Poll Loop] --> MSG{Message<br/>received?}
        MSG -->|No| LOOP
        MSG -->|Yes| DESER[Deserialize JSON]
        DESER --> MAP[Map fields to DB schema]
        MAP --> UPSERT["UPSERT into<br/>inventory_levels"]
        UPSERT --> LOOP
    end

    UPSERT --> PG[(PostgreSQL)]
```

## Module Structure

```
consumer/
├── app/
│   ├── config.py         # Pydantic settings (Kafka + Postgres DSN)
│   ├── consumer.py       # InventoryConsumer (poll loop + field mapping)
│   ├── main.py           # Entry point
│   └── db/
│       └── repository.py # InventoryRepository (idempotent UPSERT)
├── tests/
│   ├── test_consumer.py  # 2 tests
│   └── test_repository.py # 2 tests
├── Dockerfile
└── requirements.txt
```

## Step-by-Step Walkthrough

### 1. Entry Point

The consumer is started as a Python module. It initializes the `InventoryConsumer` and enters the poll loop.

```python
# consumer/app/main.py

def main():
    consumer = InventoryConsumer()
    consumer.run()

if __name__ == "__main__":
    main()
```

### 2. Consumer Initialization

On startup, the consumer creates a Kafka consumer client and a PostgreSQL connection. The `InventoryRepository` wraps all database operations.

```python
# consumer/app/consumer.py

class InventoryConsumer:
    def __init__(self):
        self._consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        })
        conn = psycopg2.connect(settings.postgres_dsn)
        self._repo = InventoryRepository(conn)
```

### 3. Poll Loop

The `run()` method subscribes to the topic and enters an infinite poll loop. Each message is deserialized and passed to `process_message()`. Errors are logged but don't crash the consumer.

```python
# consumer/app/consumer.py

def run(self) -> None:
    self._consumer.subscribe([settings.kafka_topic])

    try:
        while True:
            msg = self._consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka error: %s", msg.error())
                continue

            try:
                payload = json.loads(msg.value())
                self.process_message(payload)
            except Exception:
                logger.exception("Failed to process message at offset %s", msg.offset())
    except KeyboardInterrupt:
        logger.info("Shutting down consumer...")
    finally:
        self._consumer.close()
```

### 4. Field Mapping

The `process_message()` method maps Shopify field names to the database column names aligned with a typical warehouse inventory schema (e.g. `warehouse.stocks_new`). Integer IDs are cast to strings since the DB uses `VARCHAR`.

```python
# consumer/app/consumer.py

def process_message(self, payload: dict) -> None:
    """Maps Shopify field names to warehouse-inventory-aligned column names:
        inventory_item_id -> inventory_item_id (cast to str for VARCHAR)
        location_id       -> warehouse_location_id (cast to str for VARCHAR)
        available         -> available
    """
    updated_at = payload["updated_at"]
    if isinstance(updated_at, str):
        updated_at = datetime.fromisoformat(updated_at)

    self._repo.upsert(
        inventory_item_id=str(payload["inventory_item_id"]),
        warehouse_location_id=str(payload["location_id"]),
        available=payload.get("available"),
        updated_at=updated_at,
    )
```

Field mapping visualized:

```mermaid
flowchart LR
    subgraph "Kafka Message (Shopify)"
        A1["inventory_item_id<br/><small>int: 60000000000001</small>"]
        A2["location_id<br/><small>int: 70000000000001</small>"]
        A3["available<br/><small>int: 35</small>"]
        A4["updated_at<br/><small>str: 2026-02-01T12:28:18+00:00</small>"]
    end

    subgraph "PostgreSQL (inventory_levels)"
        B1["inventory_item_id<br/><small>VARCHAR: '60000000000001'</small>"]
        B2["warehouse_location_id<br/><small>VARCHAR: '70000000000001'</small>"]
        B3["available<br/><small>INTEGER: 35</small>"]
        B4["updated_at<br/><small>TIMESTAMPTZ</small>"]
        B5["synced_at<br/><small>TIMESTAMPTZ: NOW()</small>"]
    end

    A1 -->|"str()" | B1
    A2 -->|"str() + rename"| B2
    A3 --> B3
    A4 -->|"fromisoformat()"| B4
```

### 5. Idempotent UPSERT

The repository uses PostgreSQL's `ON CONFLICT ... DO UPDATE` with an `updated_at` guard to ensure:

- **New records** are inserted
- **Existing records** are updated only if the incoming event is newer
- **Out-of-order messages** are silently ignored (no data regression)

```python
# consumer/app/db/repository.py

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
```

How the idempotency guard works:

```mermaid
flowchart TD
    MSG[Incoming Message<br/>updated_at = T2] --> CONFLICT{Row exists for<br/>this item + location?}
    CONFLICT -->|No| INSERT[INSERT new row<br/>updated_at = T2]
    CONFLICT -->|Yes| COMPARE{"Existing<br/>updated_at < T2?"}
    COMPARE -->|Yes| UPDATE[UPDATE row<br/>updated_at = T2]
    COMPARE -->|No| SKIP[Skip — existing row<br/>is already newer]
```

This handles a common Kafka scenario: if the consumer reprocesses messages (e.g., after a restart or offset reset), older events won't overwrite newer data.

### 6. Database Schema

```sql
-- postgres/init.sql

CREATE TABLE IF NOT EXISTS inventory_levels (
    inventory_item_id       VARCHAR NOT NULL,
    warehouse_location_id   VARCHAR NOT NULL,
    variant_id              VARCHAR,
    warehouse_name          VARCHAR,
    available               INTEGER,
    updated_at              TIMESTAMPTZ NOT NULL,
    synced_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (inventory_item_id, warehouse_location_id)
);

CREATE TABLE IF NOT EXISTS warehouses (
    warehouse_location_id   VARCHAR PRIMARY KEY,
    warehouse_name          VARCHAR NOT NULL
);
```

The `warehouses` table provides a lookup for human-readable location names:

```sql
-- Query inventory with warehouse names resolved
SELECT
    il.inventory_item_id,
    w.warehouse_name,
    il.available,
    il.updated_at,
    il.synced_at
FROM inventory_levels il
LEFT JOIN warehouses w ON il.warehouse_location_id = w.warehouse_location_id
ORDER BY il.synced_at DESC;
```

## Configuration

```python
# consumer/app/config.py

class Settings(BaseSettings):
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "shopify.inventory.update"
    kafka_consumer_group: str = "inventory-consumer-group"
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "inventory"
    postgres_user: str = "inventory_user"
    postgres_password: str = "inventory_pass"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )
```

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `shopify.inventory.update` | Topic to subscribe to |
| `POSTGRES_HOST` | `postgres` | PostgreSQL host |
| `POSTGRES_PORT` | `5432` | PostgreSQL port |
| `POSTGRES_DB` | `inventory` | PostgreSQL database |
| `POSTGRES_USER` | `inventory_user` | PostgreSQL user |
| `POSTGRES_PASSWORD` | `inventory_pass` | PostgreSQL password |

## Tests

4 unit tests covering the consumer logic and repository:

| Test File | Tests | What It Covers |
|-----------|-------|----------------|
| `test_consumer.py` | 2 | Field mapping (int to str), handling `None` available |
| `test_repository.py` | 2 | Correct SQL execution + params, `None` available handling |

Run them:

```bash
cd consumer
pip install -r requirements.txt
python -m pytest tests/ -v
```

## Error Handling

| Scenario | Behavior |
|----------|----------|
| Kafka broker unreachable | Consumer retries connection (managed by `confluent-kafka`) |
| Malformed message | Logged via `logger.exception`, consumer continues to next message |
| Postgres connection lost | Consumer will crash; Docker Compose `restart: on-failure` restarts it |
| Out-of-order message | UPSERT `WHERE` clause silently skips (no data regression) |
| Duplicate message | Idempotent -- same row is updated with same values |

## Design Decisions

### Why a separate service (not part of FastAPI)?

- **Independent scaling** -- The consumer can be horizontally scaled by adding instances to the consumer group, without scaling the webhook receiver.
- **Failure isolation** -- If the consumer crashes, FastAPI keeps accepting webhooks and Kafka buffers them.
- **Different resource profile** -- The consumer is I/O bound (Kafka poll + Postgres write) while FastAPI is network bound (HTTP).

### Why `psycopg2` instead of async?

The consumer runs a synchronous poll loop (one message at a time per partition). There's no concurrency benefit from async I/O here -- the bottleneck is Kafka's message delivery rate, not database write speed.

### Why auto-commit?

For this use case, at-least-once delivery with idempotent UPSERTs is sufficient. Auto-commit simplifies the code. If exactly-once semantics were needed, manual commit after each successful UPSERT would be required.
