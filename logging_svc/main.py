import os
import time
import hazelcast
from fastapi import FastAPI

app = FastAPI()

INSTANCE_ID = os.environ.get("INSTANCE_ID", "unknown")


def get_map():
    for attempt in range(10):
        try:
            client = hazelcast.HazelcastClient(
                cluster_members=[
                    "hazelcast-1:5701",
                    "hazelcast-2:5702",
                    "hazelcast-3:5703",
                ],
                cluster_name="lab3",
                async_start=False,
                reconnect_mode=hazelcast.config.ReconnectMode.ON,
            )
            m = client.get_map("transactions").blocking()
            print(f"instance {INSTANCE_ID} connected to Hazelcast")
            return client, m
        except Exception as e:
            print(f"instance {INSTANCE_ID} hazelcast connect attempt {attempt + 1} failed: {e}")
            time.sleep(3)
    raise Exception("could not connect to Hazelcast")


hz_client, log_map = get_map()


@app.post("/log")
def add_log(data: dict):
    log_map.put(data["transaction_id"], data)
    print(f"instance {INSTANCE_ID} stored transaction {data['transaction_id']} user {data['user_id']} amount {data['amount']}")
    return {"status": "ok"}


@app.get("/logs")
def get_logs():
    return list(log_map.values())


@app.get("/logs/{user_id}")
def get_user_logs(user_id: str):
    return [v for v in log_map.values() if v["user_id"] == user_id]