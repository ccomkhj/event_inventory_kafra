import hmac
import hashlib
import base64
import json

import pytest
from httpx import AsyncClient, ASGITransport

from app.main import app
from app.config import settings


SECRET = settings.shopify_webhook_secret

VALID_PAYLOAD = {
    "inventory_item_id": 60000000000001,
    "location_id": 70000000000001,
    "available": 35,
    "updated_at": "2026-02-01T12:28:18+00:00",
}


def _sign(body: bytes) -> str:
    digest = hmac.new(SECRET.encode(), body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


@pytest.mark.asyncio
class TestWebhookEndpoint:
    async def test_valid_webhook_returns_200(self):
        body = json.dumps(VALID_PAYLOAD).encode()
        headers = {
            "x-shopify-hmac-sha256": _sign(body),
            "x-shopify-topic": "inventory_levels/update",
            "content-type": "application/json",
        }
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post("/webhooks/inventory", content=body, headers=headers)
        assert resp.status_code == 200
        assert resp.json()["status"] == "accepted"

    async def test_missing_hmac_returns_401(self):
        body = json.dumps(VALID_PAYLOAD).encode()
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post("/webhooks/inventory", content=body)
        assert resp.status_code == 401

    async def test_invalid_hmac_returns_401(self):
        body = json.dumps(VALID_PAYLOAD).encode()
        headers = {"x-shopify-hmac-sha256": "invalid"}
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post("/webhooks/inventory", content=body, headers=headers)
        assert resp.status_code == 401

    async def test_invalid_payload_returns_422(self):
        body = json.dumps({"bad": "data"}).encode()
        headers = {"x-shopify-hmac-sha256": _sign(body)}
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post("/webhooks/inventory", content=body, headers=headers)
        assert resp.status_code == 422
