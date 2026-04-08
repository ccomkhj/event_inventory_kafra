import base64
import hashlib
import hmac


def verify_shopify_hmac(body: bytes, hmac_header: str, secret: str) -> bool:
    """Verify Shopify webhook HMAC-SHA256 signature.

    Args:
        body: Raw request body bytes.
        hmac_header: Value of X-Shopify-Hmac-Sha256 header.
        secret: Shopify app client secret.

    Returns:
        True if signature is valid.
    """
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).digest()
    computed = base64.b64encode(digest).decode("utf-8")
    return hmac.compare_digest(computed, hmac_header)
