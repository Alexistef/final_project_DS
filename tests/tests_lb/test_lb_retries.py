import asyncio
import time

import httpx

from helpers import LB, backends, compose, ensure_all_healthy, state_of, wait_for

DURATION = 6   # secondes de charge
KILL_AT = 2    # panne après 2 secondes


async def main():
    failures_before = state_of("service2")["failures"]
    results = []
    stop_at = time.time() + DURATION

    async with httpx.AsyncClient(timeout=10) as c:
        async def worker():
            while time.time() < stop_at:
                r = await c.get(f"{LB}/remaining")
                results.append(r.status_code)

        async def killer():
            await asyncio.sleep(KILL_AT)
            await asyncio.to_thread(compose, "kill", "service2")

        await asyncio.gather(killer(), *(worker() for _ in range(20)))

    failures = state_of("service2")["failures"] - failures_before
    errors = [code for code in results if code != 200]
    print(f"{len(results)} requêtes, {len(errors)} erreurs vues par le client, "
          f"{failures} échecs absorbés par les retries")

    assert len(results) > 100, "Pas assez de requêtes envoyées"
    assert not errors, f"Le client a vu des erreurs: {set(errors)}"
    assert failures >= 1, "Aucun retry déclenché: la panne n'a pas eu lieu pendant la charge"
    print("TEST OK: retries")


ensure_all_healthy()
try:
    asyncio.run(main())
finally:
    compose("start", "service2")
    wait_for(lambda: state_of("service2")["healthy"], timeout=30, what="service2 réintégré")