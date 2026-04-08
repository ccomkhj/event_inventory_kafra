from unittest.mock import MagicMock

import pytest
from app.main import app


@pytest.fixture(autouse=True)
def mock_kafka_producer():
    app.state.producer = MagicMock()
    yield
    app.state.producer = None
