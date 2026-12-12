#------- Phase 3 Autoscaler --------

import asyncio
import os

from app import app   # l'application existante, inchangée

WORK_MS = float(os.getenv("WORK_MS", "50"))   # durée simulée d'une requête
WORKERS = int(os.getenv("WORKERS", "10"))     # requêtes traitées en parallèle
gate = asyncio.Semaphore(WORKERS)


@app.middleware("http")
async def limited_capacity(request, call_next):
    if request.url.path == "/health":      # le health check n'est jamais ralenti
        return await call_next(request)
    async with gate:                       # au plus WORKERS requêtes à la fois
        await asyncio.sleep(WORK_MS / 1000)
    return await call_next(request)