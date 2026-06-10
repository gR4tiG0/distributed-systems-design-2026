import os
import uuid
import json
import time
import random
import asyncio
import hazelcast
import httpx
from fastapi import FastAPI

app = FastAPI()

CONFIG_SERVER = os.environ.get("CONFIG_SERVER_URL", "http://config-server:8080")

hz_client = None
mq = None


@app.on_event("startup")
async def startup():
    global hz_client, mq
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
                print("facade connected to Hazelcast")
                return client, q
            except Exception as e:
                print(f"facade hazelcast connect attempt {attempt + 1} failed: {e}")
                time.sleep(3)
        raise Exception("could not connect to Hazelcast")

    hz_client, mq = await loop.run_in_executor(None, connect_hz)


async def get_addresses(service):
    async with httpx.AsyncClient(timeout=5.0) as client:
        r = await client.get(f"{CONFIG_SERVER}/services/{service}")
        r.raise_for_status()
        return r.json()


async def logging_post(client, addresses, path, **kwargs):
    addrs = addresses[:]
    random.shuffle(addrs)
    for addr in addrs:
        try:
            resp = await client.post(f"{addr}{path}", **kwargs)
            resp.raise_for_status()
            return resp
        except Exception:
            print(f"logging instance {addr} unavailable, trying next")
    raise Exception("all logging instances unavailable")


async def logging_get(client, addresses, path, **kwargs):
    addrs = addresses[:]
    random.shuffle(addrs)
    for addr in addrs:
        try:
            resp = await client.get(f"{addr}{path}", **kwargs)
            resp.raise_for_status()
            return resp
        except Exception:
            print(f"logging instance {addr} unavailable, trying next")
    raise Exception("all logging instances unavailable")


@app.post("/transaction")
async def post_transaction(data: dict):
    transaction_id = str(uuid.uuid4())
    msg = {
        "transaction_id": transaction_id,
        "user_id": data["user_id"],
        "amount": data["amount"],
    }

    log_addrs = await get_addresses("logging-service")
    loop = asyncio.get_running_loop()

    async with httpx.AsyncClient(timeout=10.0) as client:
        await asyncio.gather(
            logging_post(client, log_addrs, "/log", json=msg),
            loop.run_in_executor(None, mq.put, json.dumps(msg)),
        )

    return {"transaction_id": transaction_id, "status": "queued"}


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    log_addrs = await get_addresses("logging-service")
    counter_addrs = await get_addresses("counter-service")

    balance = None
    transactions = []

    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            log_resp = await logging_get(client, log_addrs, f"/logs/{user_id}")
            transactions = log_resp.json()
        except Exception as e:
            print(f"logging get failed: {e}")

        if counter_addrs:
            try:
                counter_resp = await client.get(f"{counter_addrs[0]}/balance/{user_id}")
                counter_resp.raise_for_status()
                balance = counter_resp.json().get("balance")
            except Exception as e:
                print(f"counter get failed: {e}")

    return {"balance": balance, "transactions": transactions}


@app.get("/accounts")
async def get_accounts():
    counter_addrs = await get_addresses("counter-service")
    if not counter_addrs:
        return {}
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            resp = await client.get(f"{counter_addrs[0]}/balances")
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            print(f"counter get balances failed: {e}")
            return {}
