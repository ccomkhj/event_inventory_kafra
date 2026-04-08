import json
import logging

from confluent_kafka import Producer

logger = logging.getLogger(__name__)


class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})
        self._topic = topic
        logger.info("Kafka producer initialized: servers=%s topic=%s", bootstrap_servers, topic)

    def _delivery_callback(self, err, msg):
        if err:
            logger.error("Kafka delivery failed: %s", err)
        else:
            logger.info(
                "Kafka delivery OK: topic=%s partition=%s offset=%s", msg.topic(), msg.partition(), msg.offset()
            )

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

    def flush(self, timeout: float = 5.0) -> None:
        self._producer.flush(timeout)
