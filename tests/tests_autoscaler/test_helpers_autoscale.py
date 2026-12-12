import asyncio
import subprocess
import sys
import time
from pathlib import Path

import httpx

if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tests.tests_lb.helpers import LB, backends, state_of, wait_for

NETWORK = "autoscale-net"
IMAGE = "reservation-service-sim:latest"


def docker(*args, check=True):
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} a échoué: {r.stderr.strip()}")
    return r


def healthy_count():
    """Nombre de backends réellement utilisables (sains et pas en retrait)."""
    return sum(1 for b in backends() if b["healthy"] and not b["draining"])


def managed_containers():
    return docker("ps", "-aq", "--filter", "label=managed-by=autoscaler").stdout.split()


def wait_for_single_replica():
    wait_for(lambda: healthy_count() == 1, timeout=150, interval=1, what="retour à 1 seul backend (l'autoscaler tourne-t-il ?)")


async def run_load(workers, duration, path="/remaining"):
    """Charge en boucle fermée: N clients qui enchaînent les requêtes pendant `duration` s.
    Retourne une liste de (temps_relatif, code_http, latence_s)."""
    results = []
    start = time.time()
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=workers + 10)) as c:
        async def worker():
            while time.time() - start < duration:
                t0 = time.time()
                try:
                    code = (await c.get(f"{LB}{path}")).status_code
                except httpx.HTTPError:
                    code = -1
                results.append((t0 - start, code, time.time() - t0))
        await asyncio.gather(*(worker() for _ in range(workers)))
    return results


async def sample_replicas(stop: asyncio.Event, interval=1.0):
    """Relève le nombre de backends sains chaque seconde jusqu'à ce que `stop` soit levé."""
    timeline = []
    start = time.time()
    while True:
        try:
            n = await asyncio.to_thread(healthy_count)
        except Exception:
            n = None
        timeline.append((time.time() - start, n))
        if stop.is_set():
            return timeline
        await asyncio.sleep(interval)