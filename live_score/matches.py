"""Routes 1, 2, 3, 8: create a match, list matches, get a match, health.   (Owner: Member 2)"""
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from . import cache
from . import services as svc
from .utils import (API, ApiError, check_id, choice_param, fmt_start, int_param, is_bigint, is_text, now_z,
                    parse_json, parse_time, read_json)

router = APIRouter()


def bad(message):
    return ApiError(400, "VALIDATION_ERROR", message)


def team_name(body, key):
    value = body.get(key)
    if not isinstance(value, str) or not is_text(value.strip(), 80):
        raise bad(f"{key} must be 1-80 characters")
    return value.strip()


def handle_create(body):
    """Route 1. Returns the answer body; raises ApiError for a 400 / 409."""
    match_id = body.get("match_id")
    if not is_bigint(match_id):
        raise bad("match_id must be a positive integer")
    home = team_name(body, "home_team")
    away = team_name(body, "away_team")
    try:
        start = fmt_start(parse_time(body.get("start_time")))
    except (ValueError, TypeError):
        raise bad("start_time must be an ISO 8601 time")

    # PostgreSQL decides if the id is new (PRIMARY KEY), then Redis gets its copy
    if not svc.db.insert_match(match_id, home, away, start):
        raise ApiError(409, "MATCH_ALREADY_EXISTS", "a match with this id already exists")
    cache.store_row(svc.db.get_match(match_id))
    svc.redis.publish(cache.CHANNEL, match_id)          # tells the live stream (bonus)
    return {"status": "created", "match_id": match_id}


def handle_list(params):
    """Route 2. `params` = the query string (request.query_params)."""
    status = choice_param(params, "status", "all", ("all", "live", "scheduled", "finished"))
    limit = int_param(params, "limit", 50, 1, 500)
    offset = int_param(params, "offset", 0, 0)

    if status == "all":
        ids = sorted(int(i) for i in svc.redis.smembers(cache.IDS_KEY))
    elif status == "live":                               # "live" also means half time
        ids = sorted(int(i) for i in svc.redis.smembers(cache.LIVE_KEY))
    else:
        all_ids = sorted(int(i) for i in svc.redis.smembers(cache.IDS_KEY))
        pipe = svc.redis.pipeline()
        for match_id in all_ids:
            pipe.hget(cache.match_key(match_id), "status")
        wanted = "SCHEDULED" if status == "scheduled" else "FINISHED"
        ids = []
        for match_id, st in zip(all_ids, pipe.execute()):
            if st is None:                               # expired 24 h after FULL_TIME: ask PostgreSQL
                st = (cache.read_hash(match_id) or {}).get("status")
            if st == wanted:
                ids.append(match_id)

    page = ids[offset:offset + limit]
    pipe = svc.redis.pipeline()
    for match_id in page:
        pipe.hgetall(cache.match_key(match_id))
    matches = []
    for match_id, h in zip(page, pipe.execute()):
        h = h or cache.read_hash(match_id)               # key expired: read PostgreSQL
        if h:
            matches.append(cache.match_view(match_id, h))
    return {"total": len(ids), "limit": limit, "offset": offset, "matches": matches}


def handle_get(match_id):
    """Route 3."""
    h = cache.read_hash(check_id(match_id))
    if h is None:
        raise ApiError(404, "MATCH_NOT_FOUND", "match not found")
    return cache.match_view(match_id, h)


def handle_health():
    """Route 8: 503 if Redis, the event queue or the database is unreachable."""
    try:
        svc.redis.ping()
        svc.db.ping()
        svc.bus.ping()
    except Exception:
        raise ApiError(503, "UNAVAILABLE", "Redis or the database is not reachable")
    return {"status": "ok", "time": now_z()}


# ---------------------------------------------------------------- FastAPI routes (thin: read input, call a handler)
# The handlers use the synchronous Redis / PostgreSQL clients, so they run in a worker thread (run_in_threadpool)
# and never block the event loop.
@router.post(API + "/matches")
async def create_match(request: Request):
    body = await read_json(request)
    return JSONResponse(await run_in_threadpool(handle_create, body), status_code=201)


@router.get(API + "/matches")
async def list_matches(request: Request):
    return await run_in_threadpool(handle_list, request.query_params)


@router.get(API + "/matches/{match_id}")
async def get_match(match_id: int):
    return await run_in_threadpool(handle_get, match_id)


@router.get(API + "/health")
async def health():
    return await run_in_threadpool(handle_health)
