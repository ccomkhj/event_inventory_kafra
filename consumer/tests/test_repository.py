from datetime import datetime, timezone
from unittest.mock import MagicMock

from app.db.repository import InventoryRepository


class TestInventoryRepository:
    def test_upsert_executes_correct_sql(self):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__ = lambda s: mock_cursor
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        repo = InventoryRepository(mock_conn)
        repo.upsert(
            inventory_item_id="60000000000001",
            warehouse_location_id="70000000000001",
            available=35,
            updated_at=datetime(2026, 2, 1, 12, 28, 18, tzinfo=timezone.utc),
        )

        mock_cursor.execute.assert_called_once()
        sql = mock_cursor.execute.call_args[0][0]
        params = mock_cursor.execute.call_args[0][1]

        assert "INSERT INTO inventory_levels" in sql
        assert "ON CONFLICT" in sql
        assert "updated_at <" in sql  # idempotency guard
        assert params["inventory_item_id"] == "60000000000001"
        assert params["warehouse_location_id"] == "70000000000001"
        assert params["available"] == 35
        mock_conn.commit.assert_called_once()

    def test_upsert_with_none_available(self):
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__ = lambda s: mock_cursor
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        repo = InventoryRepository(mock_conn)
        repo.upsert(
            inventory_item_id="60000000000002",
            warehouse_location_id="70000000000001",
            available=None,
            updated_at=datetime(2026, 2, 1, tzinfo=timezone.utc),
        )

        params = mock_cursor.execute.call_args[0][1]
        assert params["available"] is None
