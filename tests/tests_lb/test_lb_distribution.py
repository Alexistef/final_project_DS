import asyncio

import httpx

from helpers import LB, backends, ensure_all_healthy

N = 300


async def main():
    before = {b["url"]: b["total"] for b in backends()}
    sem = asyncio.Semaphore(50)
    async with httpx.AsyncClient(timeout=10) as c:
        async def one():
            async with sem:
                return (await c.get(f"{LB}/remaining")).status_code
        codes = await asyncio.gather(*(one() for _ in range(N)))

    assert all(code == 200 for code in codes), "Certaines requêtes ont échoué"
    after = {b["url"]: b["total"] for b in backends()}
    shares = {u: after[u] - before[u] for u in after}
    print("Requêtes par backend:", shares)

    assert sum(shares.values()) == N
    for url, n in shares.items():
        assert n >= 0.2 * N, f"{url} reçoit trop peu de trafic ({n}/{N})"
    print("TEST OK: la charge est répartie")


ensure_all_healthy()
asyncio.run(main())