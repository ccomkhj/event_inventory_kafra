import warnings

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic: str = "shopify.inventory.update"
    kafka_consumer_group: str = "inventory-consumer-group"
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "inventory"
    postgres_user: str = "inventory_user"
    postgres_password: str = "inventory_pass"
    environment: str = "development"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    class Config:
        env_file = ".env"

    def model_post_init(self, __context) -> None:
        if self.postgres_password == "inventory_pass":
            if self.environment == "production":
                raise ValueError("POSTGRES_PASSWORD must be set to a real password in production")
            warnings.warn(
                "Using default postgres password -- set POSTGRES_PASSWORD for production",
                stacklevel=2,
            )


settings = Settings()
