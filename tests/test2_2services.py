import asyncio

import httpx

#This test run until the 1000 capacity is reached randomly beetween the 2 URL, and then it checks that the remaining requests are refused with a 409 status code. It also checks that the Redis state is consistent with the expected capacity and remaining reservations.
URL_1 = "http://localhost:8001"
URL_2 = "http://localhost:8002"
CAPACITY = 1000
REQUESTS = 5000


async def main():
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=50)) as c:
        for url in (URL_1, URL_2):
            response = await c.get(f"{url}/health")
            response.raise_for_status()

        await c.post(f"{URL_1}/reset")
        sem = asyncio.Semaphore(50)

        async def one(i):
            async with sem:
                URL = [8001, 8002][i % 2]
                try:
                    resp = await c.post(f"http://localhost:{URL}/reserve/user{i}")
                except httpx.TransportError as exc:
                    raise RuntimeError(
                        f"Échec réseau pour user{i} sur localhost:{URL}"
                    ) from exc
                return resp.status_code

        codes = await asyncio.gather(*(one(i) for i in range(REQUESTS)))
        ok = codes.count(200)
        state = (await c.get(f"{URL_1}/remaining")).json()

    print(f"Réponses OK: {ok} | Refusées: {codes.count(409)} | Autres: {len(codes)-ok-codes.count(409)}")
    print(f"Etat Redis: {state}")
    assert ok == CAPACITY, "ERREUR: nombre de réservations != capacité"
    assert state["reservations"] == CAPACITY, "ERREUR: Redis incohérent"
    assert state["remaining"] == 0
    print("TEST OK: zéro surréservation")


asyncio.run(main())
