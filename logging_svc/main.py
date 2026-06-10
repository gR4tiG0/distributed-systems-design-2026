import os
import time
import hazelcast
from fastapi import FastAPI

app = FastAPI()

INSTANCE_ID = os.environ.get("INSTANCE_ID", "unknown")
HAZELCAST_MEMBERS = os.environ.get(
    "HAZELCAST_MEMBERS",
    "hazelcast-0.hazelcast:5701,hazelcast-1.hazelcast:5701,hazelcast-2.hazelcast:5701",
)


def get_map():
    members = [m.strip() for m in HAZELCAST_MEMBERS.split(",")]
    for attempt in range(15):
        try:
            client = hazelcast.HazelcastClient(
                cluster_members=members,
                cluster_name="lab5",
                async_start=False,
                reconnect_mode=hazelcast.config.ReconnectMode.ON,
            )
            m = client.get_map("transactions").blocking()
            print(f"instance {INSTANCE_ID} connected to hazelcast members {members}")
            return client, m
        except Exception as e:
            print(f"instance {INSTANCE_ID} hazelcast connect attempt {attempt + 1} failed: {e}")
            time.sleep(3)
    raise Exception("could not connect to hazelcast")


hz_client, log_map = get_map()


@app.post("/log")
def add_log(data: dict):
    log_map.put(data["transaction_id"], data)
    print(f"instance {INSTANCE_ID} stored transaction {data['transaction_id']} user {data['user_id']}")
    return {"status": "ok"}


@app.get("/logs")
def get_logs():
    return list(log_map.values())


@app.get("/logs/{user_id}")
def get_user_logs(user_id: str):
    return [v for v in log_map.values() if v["user_id"] == user_id]
