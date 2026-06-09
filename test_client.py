import asyncio
import time
import sys
import httpx

FACADE_URL = "http://localhost:8000"
N_CLIENTS = 10
N_TRANSACTIONS = 10000


async def run_client(client, user_id, n, amount=1):
    for _ in range(n):
        await client.post(
            f"{FACADE_URL}/transaction",
            json={"user_id": user_id, "amount": amount},
        )


async def reset_stats():
    async with httpx.AsyncClient() as client:
        await client.delete(f"{FACADE_URL}/stats")


async def get_stats():
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{FACADE_URL}/stats")
        return resp.json()


async def scenario1():
    print(f"Scenario 1: {N_CLIENTS} clients x {N_TRANSACTIONS} transactions, each on own account")
    await reset_stats()

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(timeout=120, limits=limits) as client:
        tasks = [
            run_client(client, f"user{i}", N_TRANSACTIONS)
            for i in range(N_CLIENTS)
        ]
        t_start = time.time()
        await asyncio.gather(*tasks)
        total = time.time() - t_start

    total_reqs = N_CLIENTS * N_TRANSACTIONS
    print(f"  Total time:  {total:.2f}s")
    print(f"  Total reqs:  {total_reqs}")
    print(f"  RPS:         {total_reqs / total:.1f}")

    stats = await get_stats()
    print(f"  requests counted: {stats['request_count']}")
    print(f"  logging-service avg latency: {stats['logging_service_avg_ms']} ms/req")
    print(f"  counter-service avg latency: {stats['counter_service_avg_ms']} ms/req")

    print("\nVerifying balances (each should be 10000):")
    async with httpx.AsyncClient() as client:
        for i in range(N_CLIENTS):
            resp = await client.get(f"{FACADE_URL}/user/user{i}")
            bal = resp.json()["balance"]
            ok = "OK" if bal == N_TRANSACTIONS else "FAIL"
            print(f"  user{i}: balance={bal} [{ok}]")


async def scenario2():
    print(f"Scenario 2: {N_CLIENTS} clients x {N_TRANSACTIONS} transactions, all on same account")
    await reset_stats()

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(timeout=120, limits=limits) as client:
        tasks = [
            run_client(client, "shared_user", N_TRANSACTIONS)
            for _ in range(N_CLIENTS)
        ]
        t_start = time.time()
        await asyncio.gather(*tasks)
        total = time.time() - t_start

    total_reqs = N_CLIENTS * N_TRANSACTIONS
    expected = total_reqs
    print(f"  Total time:  {total:.2f}s")
    print(f"  Total reqs:  {total_reqs}")
    print(f"  RPS:         {total_reqs / total:.1f}")

    stats = await get_stats()
    print(f"  requests counted: {stats['request_count']}")
    print(f"  logging-service avg latency: {stats['logging_service_avg_ms']} ms/req")
    print(f"  counter-service avg latency: {stats['counter_service_avg_ms']} ms/req")

    print(f"\nVerifying balance (should be {expected}):")
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{FACADE_URL}/user/shared_user")
        bal = resp.json()["balance"]
        ok = "OK" if bal == expected else "FAIL"
        print(f"  shared_user: balance={bal} [{ok}]")


if __name__ == "__main__":
    scenario = sys.argv[1] if len(sys.argv) > 1 else "both"

    if scenario in ("1", "both"):
        asyncio.run(scenario1())
        print()

    if scenario in ("2", "both"):
        asyncio.run(scenario2())
