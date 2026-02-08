# FastAPI Webhook Receiver

> **[Back to README](../README.md)**

The FastAPI app is the ingestion layer of the pipeline. It receives Shopify `inventory_levels/update` webhooks, verifies their authenticity, validates the payload, and publishes normalized events to Kafka. It deliberately does **not** write to the database -- that responsibility belongs to the [Consumer](./consumer.md).

## How It Works

```mermaid
flowchart TD
    subgraph "POST /webhooks/inventory"
        A[Receive HTTP POST] --> B[Read raw body bytes]
        B --> C{HMAC header<br/>present?}
        C -->|No| D[401 Missing HMAC]
        C -->|Yes| E{HMAC<br/>valid?}
        E -->|No| F[401 Invalid signature]
        E -->|Yes| G{Payload<br/>valid?}
        G -->|No| H[422 Invalid payload]
        G -->|Yes| I[Produce to Kafka]
        I --> J[200 Accepted]
    end
```

## Module Structure

```
fastapi_app/
├── app/
│   ├── config.py              # Pydantic settings (secret, Kafka)
│   ├── main.py                # FastAPI app + lifespan
│   ├── kafka/
│   │   └── producer.py        # KafkaEventProducer
│   └── webhooks/
│       ├── router.py          # POST /webhooks/inventory
│       ├── schemas.py         # InventoryLevelUpdate model
│       └── verification.py    # HMAC-SHA256 verification
├── tests/
│   ├── conftest.py            # Mock Kafka producer fixture
│   ├── test_verification.py   # 4 tests
│   ├── test_webhook_endpoint.py # 4 tests
│   └── test_producer.py       # 2 tests
├── Dockerfile
└── requirements.txt
```

## Step-by-Step Walkthrough

### 1. Application Startup (Lifespan)

When the FastAPI app starts, the `lifespan` context manager initializes a Kafka producer and attaches it to `app.state` so every request handler can access it. On shutdown, pending messages are flushed.

```python
# fastapi_app/app/main.py

@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = KafkaEventProducer(settings.kafka_bootstrap_servers, settings.kafka_topic)
    app.state.producer = producer
    yield
    producer.flush()

app = FastAPI(title="Shopify Webhook Receiver", lifespan=lifespan)
app.include_router(router)
```

### 2. Webhook Endpoint

The endpoint at `POST /webhooks/inventory` performs four steps sequentially: read body, verify HMAC, validate schema, publish to Kafka.

```python
# fastapi_app/app/webhooks/router.py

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

    return {"status": "accepted"}
```

> **Why read the raw body first?** HMAC is computed over the exact bytes Shopify sent. If FastAPI parses JSON first, re-serializing may alter whitespace or key ordering, breaking the signature.

### 3. HMAC-SHA256 Verification

Shopify signs every webhook with the app's shared secret. The verification function computes the expected signature and compares it in constant time to prevent timing attacks.

```python
# fastapi_app/app/webhooks/verification.py

def verify_shopify_hmac(body: bytes, hmac_header: str, secret: str) -> bool:
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).digest()
    computed = base64.b64encode(digest).decode("utf-8")
    return hmac.compare_digest(computed, hmac_header)
```

How the signature flows:

```mermaid
flowchart LR
    Secret[Shared Secret] --> HMAC["HMAC-SHA256(secret, body)"]
    Body[Raw Request Body] --> HMAC
    HMAC --> B64[Base64 Encode]
    B64 --> Compare["compare_digest()"]
    Header["X-Shopify-Hmac-Sha256<br/>header value"] --> Compare
    Compare -->|match| Valid[Valid]
    Compare -->|mismatch| Invalid[Invalid]
```

### 4. Payload Schema

The Pydantic model validates and types the incoming Shopify JSON. Fields are documented with their mapping to a typical warehouse inventory schema (e.g. `warehouse.stocks_new`).

```python
# fastapi_app/app/webhooks/schemas.py

class InventoryLevelUpdate(BaseModel):
    """Shopify inventory_levels/update webhook payload.

    Field mapping to warehouse inventory schema:
        inventory_item_id -> unique_inventory_id
        location_id       -> warehouse_location_id
        available         -> stockcurrent
    """
    inventory_item_id: int
    location_id: int
    available: Optional[int] = None
    updated_at: datetime
    admin_graphql_api_id: Optional[str] = None
```

Example Shopify payload:

```json
{
  "inventory_item_id": 60000000000001,
  "location_id": 70000000000001,
  "available": 35,
  "updated_at": "2026-02-01T12:28:18+00:00",
  "admin_graphql_api_id": "gid://shopify/InventoryLevel/70000000000001?inventory_item_id=60000000000001"
}
```

### 5. Kafka Producer

The producer serializes the validated payload to JSON and uses a composite key to ensure all updates for the same item+location land in the same Kafka partition (preserving order).

```python
# fastapi_app/app/kafka/producer.py

class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})
        self._topic = topic

    def send(self, event: dict) -> None:
        value = json.dumps(event, default=str).encode("utf-8")
        key = f"{event['inventory_item_id']}_{event['location_id']}".encode("utf-8")
        self._producer.produce(
            topic=self._topic,
            key=key,
            value=value,
            callback=self._delivery_callback,
        )
        self._producer.poll(0)
```

**Message key format:** `{inventory_item_id}_{location_id}`

This means updates like `60000000000001_70000000000001` always go to the same partition, so the consumer processes them in order.

## Configuration

All settings are loaded from environment variables via Pydantic:

```python
# fastapi_app/app/config.py

class Settings(BaseSettings):
    shopify_webhook_secret: str = "test-secret-for-local-dev"
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "shopify.inventory.update"

    class Config:
        env_file = ".env"
```

| Variable | Default | Description |
|----------|---------|-------------|
| `SHOPIFY_WEBHOOK_SECRET` | `test-secret-for-local-dev` | Shared secret for HMAC verification |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `shopify.inventory.update` | Target Kafka topic |

## Tests

10 unit tests covering all critical paths:

| Test File | Tests | What It Covers |
|-----------|-------|----------------|
| `test_verification.py` | 4 | Valid signature, invalid signature, tampered body, wrong secret |
| `test_webhook_endpoint.py` | 4 | Valid webhook (200), missing HMAC (401), invalid HMAC (401), bad payload (422) |
| `test_producer.py` | 2 | Message serialization + key format, flush behavior |

Run them:

```bash
cd fastapi_app
pip install -r requirements.txt
python -m pytest tests/ -v
```

## API Reference

### `POST /webhooks/inventory`

Receives a Shopify `inventory_levels/update` webhook.

**Headers:**

| Header | Required | Description |
|--------|----------|-------------|
| `X-Shopify-Hmac-Sha256` | Yes | HMAC-SHA256 signature |
| `Content-Type` | Yes | `application/json` |

**Responses:**

| Status | Body | Meaning |
|--------|------|---------|
| 200 | `{"status": "accepted"}` | Event validated and published to Kafka |
| 401 | `{"detail": "Missing HMAC header"}` | HMAC header not present |
| 401 | `{"detail": "Invalid HMAC signature"}` | Signature verification failed |
| 422 | `{"detail": "Invalid payload: ..."}` | Payload doesn't match expected schema |

### `GET /health`

Returns `{"status": "ok"}` when the service is running.
