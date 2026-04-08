import logging
from contextlib import asynccontextmanager

from app.config import settings
from app.kafka.producer import KafkaEventProducer
from app.webhooks.router import router
from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)

producer: KafkaEventProducer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = KafkaEventProducer(settings.kafka_bootstrap_servers, settings.kafka_topic)
    app.state.producer = producer
    yield
    producer.flush()


app = FastAPI(title="Shopify Webhook Receiver", lifespan=lifespan)
app.include_router(router)


@app.get("/health")
async def health():
    return {"status": "ok"}
