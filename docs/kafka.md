# Kafka Event Backbone

> **[Back to README](../README.md)** | Related: [FastAPI App (producer)](./fastapi-app.md) | [Consumer](./consumer.md)

Kafka sits between the FastAPI webhook receiver and the consumer service, acting as a durable, ordered event buffer. It decouples ingestion from processing, provides backpressure handling, and enables message replay if the consumer needs to reprocess.

## Role in the Pipeline

```mermaid
flowchart LR
    FA[FastAPI<br/><small>Producer</small>] -->|produce| T["Topic: shopify.inventory.update"]
    T -->|consume| C[Consumer Service<br/><small>Consumer Group</small>]

    style T fill:#f5a623,color:#000
```

## Configuration

Kafka runs in **KRaft mode** (no Zookeeper dependency) using the official Apache image.

```yaml
# docker-compose.yml

kafka:
  image: apache/kafka:latest
  ports:
    - "9094:9094"
  environment:
    KAFKA_NODE_ID: 0
    KAFKA_PROCESS_ROLES: controller,broker
    KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:9094
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
    KAFKA_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    CLUSTER_ID: "5L6g3nShT-eMCtK--X86sw"
  healthcheck:
    test: ["CMD-SHELL", "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"]
    interval: 10s
    timeout: 5s
    retries: 5
```

## Listeners

Kafka exposes two listeners for different access patterns:

```mermaid
flowchart TD
    subgraph "Docker Network"
        FA[FastAPI] -->|kafka:9092| K[Kafka Broker]
        C[Consumer] -->|kafka:9092| K
    end

    subgraph "Host Machine"
        CLI[kafka-console-consumer<br/>or other tools] -->|localhost:9094| K
    end
```

| Listener | Address | Protocol | Purpose |
|----------|---------|----------|---------|
| `PLAINTEXT` | `kafka:9092` | PLAINTEXT | Container-to-container (FastAPI, Consumer) |
| `EXTERNAL` | `localhost:9094` | PLAINTEXT | Host machine access (debugging, CLI tools) |
| `CONTROLLER` | `kafka:9093` | PLAINTEXT | Internal KRaft controller communication |

## Topic

| Property | Value |
|----------|-------|
| **Name** | `shopify.inventory.update` |
| **Replication factor** | 1 (single-node dev) |
| **Partitions** | 1 (default, scalable later) |
| **Retention** | Default (7 days) |

The topic is auto-created on first produce.

## Message Format

Messages are plain JSON. Each message represents a single Shopify `inventory_levels/update` event.

**Key:** `{inventory_item_id}_{location_id}` (UTF-8 encoded)

The composite key ensures that all updates for a given item at a given location are routed to the same partition, preserving chronological order per item.

**Value:**

```json
{
  "inventory_item_id": 60000000000001,
  "location_id": 70000000000001,
  "available": 35,
  "updated_at": "2026-02-01T12:28:18+00:00",
  "admin_graphql_api_id": "gid://shopify/InventoryLevel/70000000000001?inventory_item_id=60000000000001"
}
```

## How Messages Flow Through Kafka

```mermaid
sequenceDiagram
    participant P as FastAPI (Producer)
    participant B as Kafka Broker
    participant C as Consumer Service

    P->>B: produce(topic, key, value)
    B-->>P: delivery callback (ack)

    loop Poll loop
        C->>B: poll(timeout=1.0)
        B-->>C: message batch
        C->>C: process + UPSERT
    end
```

### Producer Side (FastAPI)

The `KafkaEventProducer` uses `confluent-kafka`'s `Producer` class. Messages are produced asynchronously with a delivery callback for logging.

```python
# fastapi_app/app/kafka/producer.py

def send(self, event: dict) -> None:
    value = json.dumps(event, default=str).encode("utf-8")
    key = f"{event['inventory_item_id']}_{event['location_id']}".encode("utf-8")
    self._producer.produce(
        topic=self._topic,
        key=key,
        value=value,
        callback=self._delivery_callback,
    )
    self._producer.poll(0)  # trigger callback delivery
```

### Consumer Side

The `InventoryConsumer` uses `confluent-kafka`'s `Consumer` class with auto-commit enabled. It subscribes to the topic and polls in a continuous loop.

```python
# consumer/app/consumer.py

self._consumer = Consumer({
    "bootstrap.servers": settings.kafka_bootstrap_servers,
    "group.id": settings.kafka_consumer_group,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
})
```

| Setting | Value | Why |
|---------|-------|-----|
| `group.id` | `inventory-consumer-group` | Enables consumer group coordination |
| `auto.offset.reset` | `earliest` | Process all messages from start on first join |
| `enable.auto.commit` | `True` | Offsets committed automatically after polling |

## Debugging with CLI Tools

### From the host machine (via the external listener)

```bash
# List topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Consume messages (from beginning)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic shopify.inventory.update \
  --from-beginning \
  --property print.key=true

# Describe topic details
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic shopify.inventory.update

# Check consumer group lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group inventory-consumer-group \
  --describe
```

## Design Decisions

### Why Kafka between FastAPI and Postgres?

- **Decoupling** -- FastAPI responds to Shopify immediately (200 OK) without waiting for a database write. If Postgres is slow or down, events are buffered in Kafka.
- **Durability** -- Messages are persisted to disk. If the consumer crashes, it resumes from the last committed offset.
- **Ordering** -- The composite message key ensures updates for the same inventory item are processed in order.
- **Replayability** -- Messages are retained for 7 days by default. The consumer group can be reset to reprocess events.

### Why KRaft instead of Zookeeper?

KRaft is the modern Kafka consensus protocol that replaces the Zookeeper dependency. Benefits:
- Simpler deployment (one fewer service)
- Faster startup
- Better suited for single-node development setups

## Production Considerations

| Aspect | Current (Dev) | Production |
|--------|---------------|------------|
| Nodes | 1 broker | 3+ brokers |
| Replication | 1 | 3 (min.insync.replicas=2) |
| Partitions | 1 | Based on throughput needs |
| Schema | Plain JSON | Avro/Protobuf + Schema Registry |
| Auth | None | SASL/SSL |
| Monitoring | Docker logs | Prometheus + Grafana |
