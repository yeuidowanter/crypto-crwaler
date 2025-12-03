from fastapi import FastAPI
import asyncio
from app.ingestion.binance__ws import binance_ws_listen, produce_data
from app.ingestion.kafka_producer import producer
from app.ingestion.kafka_producer import init_producer, close_producer,kafka_poller_sync, stop_poller
app = FastAPI()

@app.get("/")
async def read_root():
    return {"Hello": "World"}

@app.on_event("startup")
async def start_tasks():
    init_producer()

    asyncio.create_task(binance_ws_listen())
    asyncio.create_task(produce_data())
    asyncio.create_task(asyncio.to_thread(kafka_poller_sync))

@app.on_event("shutdown")
async def shutdown_tasks():
    close_producer()
    stop_poller()