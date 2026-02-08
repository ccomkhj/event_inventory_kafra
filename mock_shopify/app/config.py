from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    shopify_webhook_secret: str = "test-secret-for-local-dev"
    mock_shopify_target_url: str = "http://fastapi_app:8000/webhooks/inventory"
    mock_shopify_interval_seconds: int = 5

    class Config:
        env_file = ".env"


settings = Settings()
