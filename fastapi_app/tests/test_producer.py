from unittest.mock import MagicMock

from app.kafka.producer import KafkaEventProducer


class TestKafkaEventProducer:
    def test_send_serializes_and_produces(self):
        mock_confluent = MagicMock()
        producer = KafkaEventProducer.__new__(KafkaEventProducer)
        producer._producer = mock_confluent
        producer._topic = "test-topic"

        producer.send(
            {
                "inventory_item_id": 60000000000001,
                "location_id": 70000000000001,
                "available": 35,
            }
        )

        mock_confluent.produce.assert_called_once()
        call_kwargs = mock_confluent.produce.call_args
        assert call_kwargs[1]["topic"] == "test-topic"
        # Key should be {inventory_item_id}_{location_id}
        assert call_kwargs[1]["key"] == b"60000000000001_70000000000001"
        mock_confluent.poll.assert_called_once_with(0)

    def test_flush_calls_underlying_flush(self):
        mock_confluent = MagicMock()
        producer = KafkaEventProducer.__new__(KafkaEventProducer)
        producer._producer = mock_confluent

        producer.flush()

        mock_confluent.flush.assert_called_once()
