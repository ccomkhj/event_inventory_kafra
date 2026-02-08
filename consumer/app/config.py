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

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    class Config:
        env_file = ".env"


settings = Settings()
