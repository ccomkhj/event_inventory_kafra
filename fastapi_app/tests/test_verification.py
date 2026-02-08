import hmac
import hashlib
import base64
import json

from app.webhooks.verification import verify_shopify_hmac


SECRET = "test-secret"


def _sign(body: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


class TestVerifyShopifyHmac:
    def test_valid_signature_returns_true(self):
        body = json.dumps({"inventory_item_id": "60000000000001"}).encode()
        signature = _sign(body, SECRET)
        assert verify_shopify_hmac(body, signature, SECRET) is True

    def test_invalid_signature_returns_false(self):
        body = json.dumps({"inventory_item_id": "60000000000001"}).encode()
        assert verify_shopify_hmac(body, "bad-signature", SECRET) is False

    def test_tampered_body_returns_false(self):
        body = json.dumps({"inventory_item_id": "60000000000001"}).encode()
        signature = _sign(body, SECRET)
        tampered = json.dumps({"inventory_item_id": "99999999999999"}).encode()
        assert verify_shopify_hmac(tampered, signature, SECRET) is False

    def test_wrong_secret_returns_false(self):
        body = json.dumps({"inventory_item_id": "60000000000001"}).encode()
        signature = _sign(body, SECRET)
        assert verify_shopify_hmac(body, signature, "wrong-secret") is False
