import json
import logging
from datetime import datetime

import psycopg2
from app.config import settings
from app.db.repository import InventoryRepository
from confluent_kafka import Consumer, KafkaError

logger = logging.getLogger(__name__)


class InventoryConsumer:
    def __init__(self):
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )
        conn = psycopg2.connect(settings.postgres_dsn)
        self._repo = InventoryRepository(conn)
        logger.info("Consumer initialized: group=%s topic=%s", settings.kafka_consumer_group, settings.kafka_topic)

    def process_message(self, payload: dict) -> None:
        """Process a Kafka message and upsert into Postgres.

        Maps Shopify field names to warehouse-inventory-aligned column names:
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

    def run(self) -> None:
        self._consumer.subscribe([settings.kafka_topic])
        logger.info("Subscribed to %s, polling...", settings.kafka_topic)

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
                    logger.info("Received: key=%s offset=%s", msg.key(), msg.offset())
                    self.process_message(payload)
                except Exception:
                    logger.exception("Failed to process message at offset %s", msg.offset())
        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
        finally:
            self._consumer.close()
