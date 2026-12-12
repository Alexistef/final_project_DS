#------- Phase 3 Autoscaler --------

import asyncio
import os
import random
import time

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

BACKENDS = [u.strip() for u in os.getenv("BACKENDS", "").split(",") if u.strip()]
HEALTH_INTERVAL = float(os.getenv("HEALTH_INTERVAL", "2"))
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "5"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
DRAIN_TIMEOUT = float(os.getenv("DRAIN_TIMEOUT", "10"))


class Backend:
    def __init__(self, url: str):
        self.url = url
        self.active = 0        # requêtes en cours
        self.healthy = True    # sain d'après les health checks / les échecs
        self.draining = False  # en cours de retrait : plus de nouvelles requêtes
        self.total = 0         # requêtes traitées avec succès
        self.failures = 0      # échecs rencontrés


class BackendIn(BaseModel):
    url: str


backends: dict[str, Backend] = {}
client: httpx.AsyncClient
tasks: set = set()
app = FastAPI()


# ---------- Health checks ----------
async def check(b: Backend):
    try:
        r = await client.get(f"{b.url}/health", timeout=1.0)
        b.healthy = r.status_code == 200
    except httpx.HTTPError:
        b.healthy = False


async def health_loop():
    while True:
        await asyncio.gather(*(check(b) for b in list(backends.values())))
        await asyncio.sleep(HEALTH_INTERVAL)


async def probe_until_ready(b: Backend, timeout: float = 30):
    """Sonde un nouveau backend toutes les 0,25 s jusqu'à ce qu'il réponde."""
    end = time.time() + timeout
    while time.time() < end and b.url in backends:
        await check(b)
        if b.healthy:
            return
        await asyncio.sleep(0.25)


@app.on_event("startup")
async def startup():
    global client
    client = httpx.AsyncClient(
        timeout=REQUEST_TIMEOUT,
        limits=httpx.Limits(max_connections=1000, max_keepalive_connections=200),
    )
    for u in BACKENDS:
        backends[u] = Backend(u)
    app.state.health_task = asyncio.create_task(health_loop())


# ---------- Least connections ----------
def choose(exclude: set[str]) -> Backend | None:
    candidates = [b for b in backends.values()
                  if b.healthy and not b.draining and b.url not in exclude]
    if not candidates:
        return None
    fewest = min(b.active for b in candidates)
    return random.choice([b for b in candidates if b.active == fewest])


# ---------- Administration (AVANT le proxy fourre-tout) ----------
@app.get("/admin/backends")
async def admin_backends():
    return {
        "backends": [
            {"url": b.url, "healthy": b.healthy, "draining": b.draining,
             "active": b.active, "total": b.total, "failures": b.failures}
            for b in backends.values()
        ]
    }


@app.post("/admin/register")
async def admin_register(body: BackendIn):
    url = body.url.rstrip("/")
    if url not in backends:
        b = Backend(url)
        b.healthy = False  # pas de trafic tant qu'il n'a pas répondu à /health
        backends[url] = b
        t = asyncio.create_task(probe_until_ready(b))
        tasks.add(t)       # garde une référence, sinon Python peut supprimer la tâche
        t.add_done_callback(tasks.discard)
    return {"status": "registered", "url": url}


@app.post("/admin/unregister")
async def admin_unregister(body: BackendIn):
    url = body.url.rstrip("/")
    b = backends.get(url)
    if b is None:
        raise HTTPException(status_code=404, detail="unknown backend")
    b.draining = True
    waited = 0.0
    while b.active > 0 and waited < DRAIN_TIMEOUT:
        await asyncio.sleep(0.1)
        waited += 0.1
    backends.pop(url, None)
    return {"status": "removed", "drained": b.active == 0, "waited": round(waited, 1)}


# ---------- Proxy avec retries ----------
@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy(path: str, request: Request):
    body = await request.body()
    headers = {}
    if "content-type" in request.headers:
        headers["content-type"] = request.headers["content-type"]

    tried: set[str] = set()
    for _ in range(MAX_ATTEMPTS):
        b = choose(tried)
        if b is None:
            break
        tried.add(b.url)
        b.active += 1
        try:
            r = await client.request(
                request.method, f"{b.url}/{path}",
                params=request.query_params, content=body, headers=headers,
            )
        except httpx.HTTPError:
            b.healthy = False
            b.failures += 1
        else:
            if r.status_code < 500:
                b.total += 1
                return Response(content=r.content, status_code=r.status_code,
                                media_type=r.headers.get("content-type"))
            b.failures += 1
        finally:
            b.active -= 1

    return Response(content='{"detail":"no backend available"}',
                    status_code=503, media_type="application/json")