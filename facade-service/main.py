import uuid
import time
import asyncio
import httpx
from fastapi import FastAPI

app = FastAPI()

LOGGING_URL = "http://logging-service:8001"
COUNTER_URL = "http://counter-service:8002"

log_total_ms = 0.0
counter_total_ms = 0.0
request_count = 0
stats_lock = asyncio.Lock()

async def timed(client, method, url, **kwargs):
    t = time.time()
    resp = await getattr(client, method)(url, **kwargs)
    return resp, (time.time() - t) * 1000

@app.post("/transaction")
async def post_transaction(data: dict):
    global log_total_ms, counter_total_ms, request_count
    transaction_id = str(uuid.uuid4())
    msg = {
        "transaction_id": transaction_id,
        "user_id": data["user_id"],
        "amount": data["amount"],
    }

    async with httpx.AsyncClient() as client:
        (log_resp, log_ms), (counter_resp, counter_ms) = await asyncio.gather(
            timed(client, "post", f"{LOGGING_URL}/log", json=msg),
            timed(client, "post", f"{COUNTER_URL}/transaction", json=msg),
        )

    async with stats_lock:
        log_total_ms += log_ms
        counter_total_ms += counter_ms
        request_count += 1

    return {"transaction_id": transaction_id, "balance": counter_resp.json()["balance"]}

@app.get("/user/{user_id}")
async def get_user(user_id: str):
    async with httpx.AsyncClient() as client:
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