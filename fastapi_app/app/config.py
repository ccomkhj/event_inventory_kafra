import warnings

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    shopify_webhook_secret: str = "test-secret-for-local-dev"
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "shopify.inventory.update"
    environment: str = "development"

    class Config:
        env_file = ".env"

    def model_post_init(self, __context) -> None:
        if self.shopify_webhook_secret == "test-secret-for-local-dev":
            if self.environment == "production":
                raise ValueError("SHOPIFY_WEBHOOK_SECRET must be set to a real secret in production")
            warnings.warn(
                "Using default webhook secret -- set SHOPIFY_WEBHOOK_SECRET for production",
                stacklevel=2,
            )


settings = Settings()
