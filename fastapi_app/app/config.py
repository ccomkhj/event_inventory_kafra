from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    shopify_webhook_secret: str = "test-secret-for-local-dev"
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "shopify.inventory.update"

    class Config:
        env_file = ".env"


settings = Settings()
