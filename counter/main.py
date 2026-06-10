import os
import json
import asyncio
import asyncpg
import aio_pika
from fastapi import FastAPI

app = FastAPI()

DB_URL = os.environ.get("DB_URL", "postgresql://lab5:lab5@postgres:5432/lab5")
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
RABBITMQ_QUEUE = os.environ.get("RABBITMQ_QUEUE", "transactions")

pool = None
mq_connection = None


async def handle_message(message: aio_pika.IncomingMessage):
    async with message.process():
        data = json.loads(message.body)
        user_id = data["user_id"]
        amount = data["amount"]
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO balances (user_id, balance)
                VALUES ($1, $2)
                ON CONFLICT (user_id) DO UPDATE
                SET balance = balances.balance + $2
                RETURNING balance
                """,
                user_id,
                amount,
            )
        print(f"counter processed user {user_id} new balance {row['balance']}")


@app.on_event("startup")
async def startup():
    global pool, mq_connection

    for attempt in range(15):
        try:
            pool = await asyncpg.create_pool(DB_URL, max_inactive_connection_lifetime=300.0)
            async with pool.acquire() as conn:
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS balances (
                        user_id TEXT PRIMARY KEY,
                        balance NUMERIC NOT NULL DEFAULT 0
                    )
                    """
                )
            print("counter-service connected to postgres")
            break
        except Exception as e:
            print(f"postgres not ready attempt {attempt + 1}: {e}")
            await asyncio.sleep(2)
    else:
        raise Exception("could not connect to postgres")

    for attempt in range(15):
        try:
            mq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await mq_connection.channel()
            queue = await channel.declare_queue(RABBITMQ_QUEUE, durable=True)
            await queue.consume(handle_message)
            print(f"counter-service consuming from queue {RABBITMQ_QUEUE}")
            return
        except Exception as e:
            print(f"rabbitmq connect attempt {attempt + 1} failed: {e}")
            await asyncio.sleep(3)
    raise Exception("could not connect to rabbitmq")


@app.on_event("shutdown")
async def shutdown():
    if pool:
        await pool.close()
    if mq_connection:
        await mq_connection.close()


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
