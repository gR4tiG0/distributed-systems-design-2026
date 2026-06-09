from fastapi import FastAPI

app = FastAPI()

logs = {}  # transaction_id -> {transaction_id, user_id, amount}


@app.post("/log")
async def add_log(data: dict):
    logs[data["transaction_id"]] = data
    print(f"LOG: {data}")
    return {"status": "ok"}


@app.get("/logs")
async def get_logs():
    return list(logs.values())


@app.get("/logs/{user_id}")
async def get_user_logs(user_id: str):
    return [v for v in logs.values() if v["user_id"] == user_id]
