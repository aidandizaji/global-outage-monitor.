# api.py
from fastapi import FastAPI, Query
from fastapi.responses import RedirectResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from typing import Dict, Any
import os, time, json, redis, pathlib

app = FastAPI(title="Outage Monitor API", version="0.1")

# ---- CORS (dev-friendly) ----
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # tighten later for prod
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---- Redis config (works both on host and in Docker) ----
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")  # in compose we set redis
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

WINDOW_DEFAULT = 30  # seconds

# ---- Serve static UI at /ui (NOT "/") ----
static_dir = pathlib.Path(__file__).parent / "static"
if static_dir.exists():
    app.mount("/ui", StaticFiles(directory=str(static_dir), html=True), name="ui")

# Optional: redirect "/" -> "/ui"
@app.get("/")
def root():
    return RedirectResponse(url="/ui")

# ---- Helpers ----
def get_window_stats(region: str, window: int = WINDOW_DEFAULT) -> Dict[str, Any]:
    now = int(time.time())
    key = f"region:{region}:sec"
    buckets = r.zrangebyscore(key, now - window + 1, now)
    ok = err = 0
    for b in buckets:
        data = json.loads(b)
        ok += data.get("ok", 0)
        err += data.get("err", 0)
    total = ok + err
    uptime = (ok / total * 100.0) if total > 0 else 100.0
    return {
        "region": region,
        "window_sec": window,
        "ok": ok,
        "err": err,
        "uptime_pct": round(uptime, 2),
    }

# ---- API routes ----
@app.get("/v1/health/current")
def current_all(window: int = Query(WINDOW_DEFAULT, ge=5, le=600)) -> Dict[str, Any]:
    # discover regions by scanning Redis keys (fine for dev)
    regions = []
    for key in r.scan_iter(match="region:*:sec", count=200):
        region = key.split(":")[1]
        regions.append(region)
    regions = sorted(set(regions))
    stats = [get_window_stats(reg, window) for reg in regions]
    return {"window_sec": window, "regions": stats}

@app.get("/v1/health/current/{region}")
def current_one(region: str, window: int = Query(WINDOW_DEFAULT, ge=5, le=600)) -> Dict[str, Any]:
    return get_window_stats(region, window)
