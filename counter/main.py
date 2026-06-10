import os
import asyncpg
import asyncio
from fastapi import FastAPI

app = FastAPI()

DB_URL = os.environ.get("DB_URL", "postgresql://lab3:lab3@postgres:5432/lab3")

pool = None


@app.on_event("startup")
async def startup():
    global pool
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
            return
        except Exception as e:
            print(f"postgres not ready yet attempt {attempt + 1}: {e}")
            await asyncio.sleep(2)
    raise Exception("could not connect to postgres")


@app.on_event("shutdown")
async def shutdown():
    if pool:
        await pool.close()


@app.post("/transaction")
async def apply_transaction(data: dict):
    user_id = data["user_id"]
    amount = data["amount"]
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO balances (user_id, balance)
            VALUES ($1, $2)
            ON CONFLICT (user_id) DO UPDATE
            SET balance = balances.balance + $2
            RETURNING balance
        """, user_id, amount)
    print(f"counter-service user {user_id} new balance {row['balance']}")
    return {"balance": float(row["balance"])}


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