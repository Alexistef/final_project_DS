import asyncio
import os
import random

import httpx
from fastapi import FastAPI, Request, Response

BACKENDS = [u.strip() for u in os.getenv("BACKENDS", "").split(",") if u.strip()]
HEALTH_INTERVAL = float(os.getenv("HEALTH_INTERVAL", "2"))
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "5"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))


class Backend:
    def __init__(self, url: str):
        self.url = url
        self.active = 0       # requêtes en cours (sert à least connections)
        self.healthy = True   # le LB n'envoie rien aux backends non sains
        self.total = 0        # requêtes traitées avec succès (pour les tests)
        self.failures = 0     # échecs rencontrés (pour les tests)


backends: dict[str, Backend] = {}
client: httpx.AsyncClient
app = FastAPI()


# ---------- Health checks (détection active) ----------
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
    candidates = [b for b in backends.values() if b.healthy and b.url not in exclude]
    if not candidates:
        return None
    fewest = min(b.active for b in candidates)
    return random.choice([b for b in candidates if b.active == fewest])


# ---------- Routes d'administration (définies AVANT le proxy) ----------
@app.get("/admin/backends")
async def admin_backends():
    return {
        "backends": [
            {"url": b.url, "healthy": b.healthy, "active": b.active,
            "total": b.total, "failures": b.failures}
            for b in backends.values()
        ]
    }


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
            b.healthy = False      # détection passive : on retire tout de suite
            b.failures += 1
        else:
            if r.status_code < 500:
                b.total += 1
                return Response(content=r.content, status_code=r.status_code,
                                media_type=r.headers.get("content-type"))
            b.failures += 1        # 5xx : on réessaie ailleurs
        finally:
            b.active -= 1

    return Response(content='{"detail":"no backend available"}',
                    status_code=503, media_type="application/json")