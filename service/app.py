import os
import redis.asyncio as redis
from fastapi import FastAPI, HTTPException

app = FastAPI()
r = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=6379, decode_responses=True)

EVENT = "event:1"
CAPACITY = int(os.getenv("CAPACITY", "1000"))

# Atomique : Redis exécute tout le script sans interruption
RESERVE_LUA = """
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
  return 2
end
local left = tonumber(redis.call('GET', KEYS[1]))
if left and left > 0 then
  redis.call('DECR', KEYS[1])
  redis.call('SADD', KEYS[2], ARGV[1])
  return 1
end
return 0
"""

@app.on_event("startup")
async def init():
    # SETNX : n'initialise que si la clé n'existe pas (évite de réinitialiser
    # quand plusieurs copies du service démarrent)
    await r.setnx(f"{EVENT}:remaining", CAPACITY)
    app.state.reserve = r.register_script(RESERVE_LUA)

@app.post("/reserve/{user_id}")
async def reserve(user_id: str):
    ok = await app.state.reserve(keys=[f"{EVENT}:remaining", f"{EVENT}:reservations"], args=[user_id])
    if ok == 1:
        return {"status": "reserved", "user": user_id}
    elif ok == 2:
        return {"status": "already reserved", "user": user_id}
    raise HTTPException(status_code=409, detail="sold out")

@app.get("/remaining")
async def remaining():
    left = await r.get(f"{EVENT}:remaining")
    count = await r.scard(f"{EVENT}:reservations")
    return {"remaining": int(left), "reservations": count}

@app.post("/reset")
async def reset():
    # Utile pour les tests : remet l'événement à zéro
    await r.set(f"{EVENT}:remaining", CAPACITY)
    await r.delete(f"{EVENT}:reservations")
    return {"status": "reset"}

@app.get("/health")
async def health():
    return {"status": "ok"}