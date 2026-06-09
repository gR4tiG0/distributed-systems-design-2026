import asyncio
from fastapi import FastAPI

app = FastAPI()

balances = {}  # user_id -> balance
lock = asyncio.Lock()


@app.post("/transaction")
async def apply_transaction(data: dict):
    async with lock:
        user_id = data["user_id"]
        amount = data["amount"]
        balances[user_id] = balances.get(user_id, 0) + amount
        return {"balance": balances[user_id]}


@app.get("/balance/{user_id}")
async def get_balance(user_id: str):
    return {"balance": balances.get(user_id, 0)}


@app.get("/balances")
async def get_balances():
    return balances
