from fastapi import FastAPI

app = FastAPI()
registry = {}


@app.post("/register")
def register(data: dict):
    service = data["service"]
    address = data["address"]
    if service not in registry:
        registry[service] = []
    if address not in registry[service]:
        registry[service].append(address)
    print(f"registered {service} at {address}")
    return {"status": "ok"}


@app.get("/services/{service}")
def get_service(service: str):
    return registry.get(service, [])
