# Event-Driven Inventory Sync from Shopify

## 1. Background & Problem

The current pipeline syncs Shopify inventory data **once per day** via the Shopify API and Airflow.
This leads to **stale inventory data** on customer-facing webpages, while Shopify itself always shows near–real-time values.

Goal:
Move from a **batch-based pull model** to an **event-driven push model** so inventory updates propagate almost immediately.

---

## 2. Target Architecture (High Level)

Key idea:
Shopify **pushes events** → our system **reacts** → database updates incrementally.

Core components:

1. **Shopify Webhooks** – emits inventory update events
2. **FastAPI Backend** – webhook receiver & event publisher
3. **Kafka** – durable event backbone
4. **Kafka Consumer Service** – applies business logic
5. **Postgres** – serves up-to-date inventory to the web
6. **S3 Data Lake** – continues to store daily historical snapshots

---

## 3. Event Flow Overview

1. Inventory changes in Shopify
2. Shopify triggers a webhook (HTTP POST)
3. FastAPI validates and accepts the event
4. FastAPI publishes the event to Kafka
5. A Kafka consumer processes the event
6. Postgres inventory table is updated
7. Webpage reads fresh data from Postgres

---

## 4. Mermaid Architecture Diagram

```mermaid
flowchart LR
    Shopify[Shopify Inventory Change]
    Webhook[FastAPI Webhook Endpoint]
    Kafka[(Kafka Topic)]
    Consumer[Kafka Consumer Service]
    Postgres[(Postgres DB)]
    S3[(S3 Data Lake)]
    Web[Web Application]

    Shopify -->|Webhook Event| Webhook
    Webhook -->|Produce Event| Kafka
    Kafka -->|Consume Event| Consumer
    Consumer -->|Update| Postgres
    Consumer -->|Optional Daily Batch| S3
    Postgres -->|Query| Web
```

---

## 5. Component Responsibilities

### 5.1 Shopify

* Webhook topics:

  * `inventory_levels/update`
  * (optional) `orders/create`, `products/update`
* Authentication:

  * OAuth / app credentials via Shopify Partner Dashboard
  * Webhook verification via HMAC signature (shared secret)

> Shopify does **not** require JWT from your side for webhooks.
> Verification is done via request signature validation.

---

### 5.2 FastAPI (Webhook Receiver)

Responsibilities:

* Expose a public HTTPS endpoint
* Verify Shopify webhook signature
* Validate payload schema
* Publish normalized events to Kafka

Important:

* **FastAPI should NOT update Postgres directly**
* Keep it thin: accept → validate → publish

Why:

* Avoid coupling request latency to DB writes
* Kafka becomes your durability & retry layer

---

### 5.3 Kafka (Event Backbone)

Kafka provides:

* Durable event storage
* Backpressure handling
* Replayability
* Decoupling between ingestion and processing

Deployment:

* Runs as a **separate service**
* Docker image or managed Kafka
* In Kubernetes: its own StatefulSet / Helm chart

FastAPI interacts with Kafka as a **producer** only.

---

### 5.4 Kafka Consumer Service

Responsibilities:

* Subscribe to inventory topic
* Apply business logic (idempotency, deduplication)
* Update Postgres
* Optionally batch events into S3

Implementation options:

* Python (confluent-kafka, aiokafka)
* Java (most mature Kafka ecosystem)

Deployment:

* **Separate pod**
* Scales independently of FastAPI
* Communicates with Kafka via Kafka protocol (not HTTP)

---

### 5.5 Postgres

* Stores **current inventory state**
* Optimized for read-heavy web access
* Updated incrementally by consumer

Schema note:

* Use `(shop_id, product_id, location_id)` as natural keys
* Consider optimistic locking or UPSERTs

---

### 5.6 S3 Data Lake (Existing)

* Keep your daily batch job
* Acts as:

  * Audit log
  * Historical analytics source
  * Recovery fallback

Kafka does **not** replace your data lake.

---

## 6. Kubernetes Deployment Model

| Component       | Pod / Service         |
| --------------- | --------------------- |
| FastAPI         | Deployment            |
| Kafka Broker    | StatefulSet           |
| Kafka Consumer  | Deployment            |
| Postgres        | StatefulSet / Managed |
| Airflow (batch) | Existing              |

Kafka and consumer **never run in the same pod**.

---

## 7. Estimated Work Effort (First Production-Ready Version)

These are **realistic engineering estimates**, not optimistic ones.

| Task                                         | Estimated Hours |
| -------------------------------------------- | --------------- |
| Shopify app setup & webhook config           | 2–4             |
| FastAPI webhook endpoint + HMAC verification | 4–6             |
| Kafka local + Docker/K8s setup               | 6–10            |
| Kafka producer integration (FastAPI)         | 2–4             |
| Kafka consumer implementation                | 6–10            |
| Postgres schema & UPSERT logic               | 3–5             |
| Observability (logs, retries, DLQ)           | 4–6             |
| End-to-end testing                           | 4–6             |

**Total:** ~**30–45 hours**

---

## 8. Critical Reality Check (Important)

Be aware:

* **Kafka may be overkill** if:

  * Inventory volume is low
  * You only need near-real-time (seconds acceptable)
  * Ops overhead is a concern

Alternatives to Kafka:

* AWS SQS + Lambda
* Google Pub/Sub
* Redis Streams
* Direct async DB writes with retry queue

Kafka is justified if:

* You expect scale
* You need replayability
* Multiple downstream consumers will appear

---

## 9. Final Recommendation

Start with:

* Webhooks + FastAPI
* Kafka **only if** you expect growth or multi-consumer needs

Design clean boundaries now so replacing Kafka later is possible.

If you want, next we can:

* Draft the **exact webhook payload schema**
* Define **idempotency strategy**
* Compare Kafka vs SQS concretely for your traffic size
