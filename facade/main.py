import uuid
import time
import asyncio
import os
import json
import httpx
import aio_pika
from fastapi import FastAPI

app = FastAPI()

LOGGING_URL = os.environ.get("LOGGING_URL", "http://logging-service:8001")
COUNTER_URL = os.environ.get("COUNTER_URL", "http://counter-service:8002")
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
RABBITMQ_QUEUE = os.environ.get("RABBITMQ_QUEUE", "transactions")

log_total_ms = 0.0
counter_total_ms = 0.0
request_count = 0
stats_lock = asyncio.Lock()

mq_connection = None
mq_channel = None


@app.on_event("startup")
async def startup():
    global mq_connection, mq_channel
    for attempt in range(15):
        try:
            mq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            mq_channel = await mq_connection.channel()
            await mq_channel.declare_queue(RABBITMQ_QUEUE, durable=True)
            print(f"facade connected to rabbitmq queue {RABBITMQ_QUEUE}")
            return
        except Exception as e:
            print(f"rabbitmq connect attempt {attempt + 1} failed: {e}")
            await asyncio.sleep(3)
    raise Exception("could not connect to rabbitmq")


@app.on_event("shutdown")
async def shutdown():
    if mq_connection:
        await mq_connection.close()


@app.post("/transaction")
async def post_transaction(data: dict):
    global log_total_ms, counter_total_ms, request_count
    transaction_id = str(uuid.uuid4())
    msg = {
        "transaction_id": transaction_id,
        "user_id": data["user_id"],
        "amount": data["amount"],
    }

    async def do_log():
        t = time.time()
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(f"{LOGGING_URL}/log", json=msg)
            resp.raise_for_status()
        return (time.time() - t) * 1000

    async def do_mq():
        t = time.time()
        await mq_channel.default_exchange.publish(
            aio_pika.Message(
                body=json.dumps(msg).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=RABBITMQ_QUEUE,
        )
        return (time.time() - t) * 1000

    log_ms, mq_ms = await asyncio.gather(do_log(), do_mq())

    async with stats_lock:
        log_total_ms += log_ms
        counter_total_ms += mq_ms
        request_count += 1

    return {"transaction_id": transaction_id}


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    async with httpx.AsyncClient(timeout=10.0) as client:
        log_resp, counter_resp = await asyncio.gather(
            client.get(f"{LOGGING_URL}/logs/{user_id}"),
            client.get(f"{COUNTER_URL}/balance/{user_id}"),
        )
    return {
        "balance": counter_resp.json()["balance"],
        "transactions": log_resp.json(),
    }


@app.get("/accounts")
async def get_accounts():
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{COUNTER_URL}/balances")
    return resp.json()


@app.get("/stats")
async def get_stats():
    avg_log = round(log_total_ms / request_count, 2) if request_count else 0
    avg_counter = round(counter_total_ms / request_count, 2) if request_count else 0
    return {
        "request_count": request_count,
        "logging_service_avg_ms": avg_log,
        "counter_service_avg_ms": avg_counter,
    }


@app.delete("/stats")
async def reset_stats():
    global log_total_ms, counter_total_ms, request_count
    async with stats_lock:
        log_total_ms = 0.0
        counter_total_ms = 0.0
        request_count = 0
    return {"status": "reset"}
