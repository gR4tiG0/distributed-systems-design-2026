import asyncio
import aiohttp
import sys
import time

BASE_URL = sys.argv[2] if len(sys.argv) > 2 else "http://localhost:8000"


async def send_transaction(session, user_id, amount):
    async with session.post(f"{BASE_URL}/transaction", json={"user_id": user_id, "amount": amount}) as resp:
        return await resp.json()


async def run_scenario(scenario, n_clients, n_transactions):
    print(f"scenario: {scenario}, {n_clients} clients x {n_transactions} transactions")

    async with aiohttp.ClientSession() as session:
        await session.delete(f"{BASE_URL}/stats")

    start = time.time()

    async def client_work(user_id):
        async with aiohttp.ClientSession() as session:
            for _ in range(n_transactions):
                await send_transaction(session, user_id, 1)

    if scenario == "10accounts":
        tasks = [client_work(f"user{i}") for i in range(n_clients)]
    else:
        tasks = [client_work("user0") for _ in range(n_clients)]

    await asyncio.gather(*tasks)

    elapsed = time.time() - start
    total_requests = n_clients * n_transactions
    rps = round(total_requests / elapsed, 2)

    print(f"total time: {round(elapsed, 2)}s")
    print(f"total requests: {total_requests}")
    print(f"requests per second: {rps}")

    async with aiohttp.ClientSession() as session:
        async with session.get(f"{BASE_URL}/stats") as resp:
            stats = await resp.json()
    print(f"logging-service avg latency: {stats['logging_service_avg_ms']} ms/req")
    print(f"counter-service avg latency: {stats['counter_service_avg_ms']} ms/req")

    print("checking balances...")
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{BASE_URL}/accounts") as resp:
            balances = await resp.json()
    print(f"balances: {balances}")


if __name__ == "__main__":
    scenario = sys.argv[1] if len(sys.argv) > 1 else "10accounts"
    asyncio.run(run_scenario(scenario, n_clients=10, n_transactions=10000))
