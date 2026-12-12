import asyncio
import sys
from pathlib import Path

import httpx

if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

try:
    from .test_helpers_autoscale import (
        IMAGE,
        LB,
        NETWORK,
        backends,
        docker,
        run_load,
        state_of,
        wait_for,
    )
except ImportError:
    from test_helpers_autoscale import (
        IMAGE,
        LB,
        NETWORK,
        backends,
        docker,
        run_load,
        state_of,
        wait_for,
    )

NAME = "test-extra"
URL = f"http://{NAME}:8000"


async def run_register_unregister_test():
    docker("rm", "-f", NAME, check=False)
    docker("run", "-d", "--name", NAME, "--network", NETWORK,"-e", "REDIS_HOST=redis", IMAGE)
    try:
        r = httpx.post(f"{LB}/admin/register", json={"url": URL}, timeout=5)
        assert r.status_code == 200, f"register a échoué: {r.text}"

        t = wait_for(lambda: state_of(NAME)["healthy"], timeout=20, interval=0.2,what=f"{NAME} devenu sain")
        print(f"{NAME} opérationnel après {t:.1f}s")

        load = asyncio.create_task(run_load(20, 8))
        await asyncio.sleep(4)
        received = state_of(NAME)["total"]
        assert received > 0, "Le nouveau backend n'a reçu aucune requête"
        print(f"{NAME} a déjà traité {received} requêtes")

        resp = await asyncio.to_thread(
            httpx.post, f"{LB}/admin/unregister", json={"url": URL}, timeout=20)
        assert resp.status_code == 200, resp.text
        info = resp.json()
        print(f"Retrait: {info}")
        assert info["drained"], "Des requêtes étaient encore en cours au retrait"

        results = await load
        errors = [c for _, c, _ in results if c != 200]
        print(f"{len(results)} requêtes, {len(errors)} erreurs côté client")
        assert not errors, f"Le client a vu des erreurs: {set(errors)}"
        assert all(NAME not in b["url"] for b in backends()), "Backend toujours listé"
        print("TEST OK: ajout et retrait à chaud sans aucune erreur")
    finally:
        docker("rm", "-f", NAME, check=False)


def test_register_unregister_backend():
    asyncio.run(run_register_unregister_test())


if __name__ == "__main__":
    test_register_unregister_backend()