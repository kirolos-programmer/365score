"""Route 9: ingest counters.   (Owner: Member 5)"""
import time

from fastapi import APIRouter
from starlette.concurrency import run_in_threadpool

from . import cache
from . import services as svc
from .utils import API

router = APIRouter()
STARTED = time.time()

FIELDS = ("events_received", "events_applied", "events_duplicate", "events_stale", "events_rejected", "requests")


def handle_stats():
    counters = svc.redis.hgetall(cache.STATS_KEY)      # the API and the consumer both write here
    data = {name: int(counters.get(name, 0)) for name in FIELDS[:5]}
    data["events_per_sec"] = cache.events_per_sec()
    data["requests"] = int(counters.get("requests", 0))
    data["matches"] = svc.redis.scard(cache.IDS_KEY)
    data["uptime_sec"] = round(time.time() - STARTED, 1)
    return data


@router.get(API + "/stats")
async def stats():
    return await run_in_threadpool(handle_stats)
