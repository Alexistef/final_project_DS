import asyncio

import httpx

try:
    from .test_helpers_autoscale import LB, sample_replicas, wait_for_single_replica
except ImportError:
    from test_helpers_autoscale import LB, sample_replicas, wait_for_single_replica

CAPACITY = 1000
REQUESTS = 8000


async def run_overbooking_test():
    stop = asyncio.Event()
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=200)) as c:
        await c.post(f"{LB}/reset")
        sem = asyncio.Semaphore(100)

        async def one(i):
            async with sem:
                try:
                    return (await c.post(f"{LB}/reserve/user{i}")).status_code
                except httpx.HTTPError:
                    return -1

        async def sale():
            codes = await asyncio.gather(*(one(i) for i in range(REQUESTS)))
            stop.set()
            return codes

        codes, timeline = await asyncio.gather(sale(), sample_replicas(stop))
        state = (await c.get(f"{LB}/remaining")).json()

    peak = max(n for _, n in timeline if n)
    ok, sold_out = codes.count(200), codes.count(409)
    other = len(codes) - ok - sold_out
    print(f"OK: {ok} | Complet (409): {sold_out} | Autres: {other}")
    print(f"Pic de réplicas: {peak} | Etat Redis: {state}")

    assert peak >= 2, "L'autoscaler n'a pas réagi pendant la vente"
    assert other == 0, f"Erreurs vues par les clients: {set(codes) - {200, 409}}"
    assert state["reservations"] <= CAPACITY, "SURRESERVATION !"
    assert state["remaining"] + state["reservations"] == CAPACITY, "Incohérence: place perdue"
    assert state["reservations"] == CAPACITY and state["remaining"] == 0
    assert ok == CAPACITY, "Confirmations clients != réservations Redis"
    print("TEST OK: zéro surréservation pendant l'autoscaling")


def test_overbooking_during_autoscaling():
    wait_for_single_replica()
    asyncio.run(run_overbooking_test())


if __name__ == "__main__":
    test_overbooking_during_autoscaling()