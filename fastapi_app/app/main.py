import logging

from fastapi import FastAPI
from app.webhooks.router import router

logging.basicConfig(level=logging.INFO)

app = FastAPI(title="Shopify Webhook Receiver")
app.include_router(router)


@app.get("/health")
async def health():
    return {"status": "ok"}
