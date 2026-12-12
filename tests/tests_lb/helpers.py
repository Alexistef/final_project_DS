import os
import subprocess
import time

import httpx

LB = "http://localhost:8000"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def compose(*args):
    """Exécute `docker compose <args>` depuis la racine du projet."""
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def backends():
    return httpx.get(f"{LB}/admin/backends", timeout=5).json()["backends"]


def state_of(name):
    return next(b for b in backends() if name in b["url"])


def wait_for(cond, timeout=20, interval=0.3, what="la condition"):
    """Attend que cond() soit vraie, renvoie le temps attendu."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            if cond():
                return time.time() - start
        except Exception:
            pass
        time.sleep(interval)
    raise AssertionError(f"Timeout: {what} jamais atteinte en {timeout}s")


def ensure_all_healthy():
    wait_for(lambda: all(b["healthy"] for b in backends()), what="tous les backends sains")