import asyncio, httpx, sys

URL = "http://localhost:8001"
CAPACITY = 1000
REQUESTS = 5000

#This test run until the 1000 capacity is reached, and then it checks that the remaining requests are refused with a 409 status code. It also checks that the Redis state is consistent with the expected capacity and remaining reservations.
async def main():
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=200)) as c:
        await c.post(f"{URL}/reset")
        sem = asyncio.Semaphore(200) #c'est le nombre de tache autorisée à continué le code, s'il y a 200 taches en cours les autres doivent attendre

        async def one(i):
            async with sem:
                resp = await c.post(f"{URL}/reserve/user{i}")
                return resp.status_code

        codes = await asyncio.gather(*(one(i) for i in range(REQUESTS)))
        ok = codes.count(200)
        state = (await c.get(f"{URL}/remaining")).json()

    print(f"Réponses OK: {ok} | Refusées: {codes.count(409)} | Autres: {len(codes)-ok-codes.count(409)}")
    print(f"Etat Redis: {state}")
    assert ok == CAPACITY, "ERREUR: nombre de réservations != capacité"
    assert state["reservations"] == CAPACITY, "ERREUR: Redis incohérent"
    assert state["remaining"] == 0
    print("TEST OK: zéro surréservation")

asyncio.run(main())