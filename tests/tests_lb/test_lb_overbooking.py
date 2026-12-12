import asyncio

import httpx

from helpers import LB, compose, ensure_all_healthy, state_of, wait_for

CAPACITY = 1000
REQUESTS = 8000
KILL_AFTER = 0.1


async def main():
    failures_before = state_of("service2")["failures"]

    async with httpx.AsyncClient(timeout=15, limits=httpx.Limits(max_connections=200)) as c:
        await c.post(f"{LB}/reset")
        sem = asyncio.Semaphore(100)

        async def one(i):
            async with sem:
                try:
                    return (await c.post(f"{LB}/reserve/user{i}")).status_code
                except httpx.HTTPError:
                    return -1

        async def killer():
            await asyncio.sleep(KILL_AFTER)
            await asyncio.to_thread(compose, "kill", "service2")

        res = await asyncio.gather(killer(), *(one(i) for i in range(REQUESTS)))
        codes = res[1:]
        state = (await c.get(f"{LB}/remaining")).json()

    ok = codes.count(200)
    sold_out = codes.count(409)
    other = len(codes) - ok - sold_out
    failures = state_of("service2")["failures"] - failures_before
    print(f"OK: {ok} | Complet (409): {sold_out} | Autres: {other}")
    print(f"Echecs absorbés par retries: {failures} | Etat Redis: {state}")

    assert failures >= 1, "La panne n'a pas eu lieu pendant la charge, relance le test"
    assert state["reservations"] <= CAPACITY, "SURRESERVATION !"
    assert state["remaining"] + state["reservations"] == CAPACITY, \
        "Incohérence: des places ont été décrémentées sans réservation"
    assert state["reservations"] == CAPACITY and state["remaining"] == 0
    assert ok == CAPACITY, "Un client a reçu une confirmation incohérente avec Redis"
    print("TEST OK: zéro surréservation malgré la panne")


ensure_all_healthy()
try:
    asyncio.run(main())
finally:
    compose("start", "service2")
    wait_for(lambda: state_of("service2")["healthy"], timeout=30, what="service2 réintégré")