"""Routes 4, 5: live score (hot path) and the match timeline.   (Owner: Member 4)"""
import json

from fastapi import APIRouter, Request
from starlette.concurrency import run_in_threadpool

from . import cache
from . import services as svc
from .utils import API, ApiError, check_id, int_param

router = APIRouter()


def handle_score(match_id):
    """Route 4."""
    h = cache.read_hash(check_id(match_id))   # Redis; if the key is missing it reads PostgreSQL and refills Redis
    if h is None:
        raise ApiError(404, "MATCH_NOT_FOUND", "match not found")
    return cache.score_view(match_id, h)


def handle_timeline(match_id, params):
    """Route 5."""
    if not cache.is_known(check_id(match_id)):
        raise ApiError(404, "MATCH_NOT_FOUND", "match not found")
    after_seq = int_param(params, "after_seq", 0, 0)
    limit = int_param(params, "limit", 100, 1, 1000)

    key = cache.events_key(match_id)
    if svc.redis.exists(key):
        raw = svc.redis.zrangebyscore(key, f"({after_seq}", "+inf", start=0, num=limit)   # seq > after_seq
        events = [json.loads(x) for x in raw]
    else:                                  # Redis has no timeline (expired): PostgreSQL has it
        events = svc.db.get_events(match_id, after_seq, limit)
    return {"match_id": match_id, "events": events}


@router.get(API + "/matches/{match_id}/score")
async def live_score(match_id: int):
    return await run_in_threadpool(handle_score, match_id)


@router.get(API + "/matches/{match_id}/events")
async def timeline(match_id: int, request: Request):
    return await run_in_threadpool(handle_timeline, match_id, request.query_params)
