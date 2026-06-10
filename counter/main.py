import os
import json
import time
import asyncio
import threading
import hazelcast
import asyncpg
import httpx
from fastapi import FastAPI

app = FastAPI()

CONFIG_SERVER = os.environ.get("CONFIG_SERVER_URL", "http://config-server:8080")
MY_ADDRESS = os.environ.get("MY_ADDRESS", "http://counter-service:8002")
DB_URL = os.environ.get("DB_URL", "postgresql://lab4:lab4@postgres:5432/lab4")

pool = None
hz_client = None
mq = None
async_queue = None


def hz_consumer_thread(q, loop):
    while True:
        try:
            item = q.poll(1)
            if item is not None:
                asyncio.run_coroutine_threadsafe(async_queue.put(item), loop)
        except Exception as e:
            print(f"counter consumer thread error: {e}")
            time.sleep(1)


async def db_consumer():
    while True:
        item = await async_queue.get()
        try:
            data = json.loads(item)
            user_id = data["user_id"]
            amount = data["amount"]
            async with pool.acquire() as conn:
                row = await conn.fetchrow("""
                    INSERT INTO balances (user_id, balance) VALUES ($1, $2)
                    ON CONFLICT (user_id) DO UPDATE SET balance = balances.balance + $2
                    RETURNING balance
                """, user_id, float(amount))
            print(f"counter applied transaction user {user_id} amount {amount} new balance {row['balance']}")
        except Exception as e:
            print(f"counter db_consumer error: {e}")


@app.on_event("startup")
async def startup():
    global pool, hz_client, mq, async_queue

    async_queue = asyncio.Queue()

    for attempt in range(10):
        try:
            pool = await asyncpg.create_pool(DB_URL, max_inactive_connection_lifetime=300.0)
            async with pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS balances (
                        user_id TEXT PRIMARY KEY,
                        balance NUMERIC NOT NULL DEFAULT 0
                    )
                """)
            print("counter-service connected to postgres")
            break
        except Exception as e:
            print(f"postgres not ready attempt {attempt + 1}: {e}")
            await asyncio.sleep(2)
    else:
        raise Exception("could not connect to postgres")

    loop = asyncio.get_running_loop()

    def connect_hz():
        for attempt in range(10):
            try:
                client = hazelcast.HazelcastClient(
                    cluster_members=["hazelcast-1:5701", "hazelcast-2:5702", "hazelcast-3:5703"],
                    cluster_name="lab4",
                    async_start=False,
                    reconnect_mode=hazelcast.config.ReconnectMode.ON,
                )
                q = client.get_queue("counter-transactions").blocking()
                print("counter-service connected to Hazelcast")
                return client, q
            except Exception as e:
                print(f"counter hazelcast connect attempt {attempt + 1} failed: {e}")
                time.sleep(3)
        raise Exception("could not connect to Hazelcast")

    hz_client, mq = await loop.run_in_executor(None, connect_hz)

    t = threading.Thread(target=hz_consumer_thread, args=(mq, loop), daemon=True)
    t.start()

    asyncio.create_task(db_consumer())

    for attempt in range(10):
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.post(
                    f"{CONFIG_SERVER}/register",
                    json={"service": "counter-service", "address": MY_ADDRESS},
                )
                r.raise_for_status()
            print(f"counter-service registered with config-server as {MY_ADDRESS}")
            break
        except Exception as e:
            print(f"counter config-server register attempt {attempt + 1} failed: {e}")
            await asyncio.sleep(2)


@app.on_event("shutdown")
async def shutdown():
    if pool:
        await pool.close()


@app.get("/balance/{user_id}")
async def get_balance(user_id: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT balance FROM balances WHERE user_id = $1", user_id)
    return {"balance": float(row["balance"]) if row else 0}


@app.get("/balances")
async def get_balances():
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT user_id, balance FROM balances")
    return {r["user_id"]: float(r["balance"]) for r in rows}
