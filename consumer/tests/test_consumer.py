import json
from unittest.mock import MagicMock
from datetime import datetime, timezone

from app.consumer import InventoryConsumer


class TestInventoryConsumer:
    def test_process_message_calls_repository_upsert(self):
        mock_repo = MagicMock()
        consumer = InventoryConsumer.__new__(InventoryConsumer)
        consumer._repo = mock_repo

        payload = {
            "inventory_item_id": 60000000000001,
            "location_id": 70000000000001,
            "available": 35,
            "updated_at": "2026-02-01T12:28:18+00:00",
        }
        consumer.process_message(payload)

        mock_repo.upsert.assert_called_once_with(
            inventory_item_id="60000000000001",
            warehouse_location_id="70000000000001",
            available=35,
            updated_at=datetime(2026, 2, 1, 12, 28, 18, tzinfo=timezone.utc),
        )

    def test_process_message_handles_none_available(self):
        mock_repo = MagicMock()
        consumer = InventoryConsumer.__new__(InventoryConsumer)
        consumer._repo = mock_repo

        payload = {
            "inventory_item_id": 60000000000002,
            "location_id": 70000000000001,
            "available": None,
            "updated_at": "2026-06-15T12:00:00+00:00",
        }
        consumer.process_message(payload)

        call_kwargs = mock_repo.upsert.call_args[1]
        assert call_kwargs["available"] is None
        assert call_kwargs["warehouse_location_id"] == "70000000000001"
