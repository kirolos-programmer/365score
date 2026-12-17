"""Routes 6, 7: ingest one event / many events.   (Owner: Member 3)

Flow:  validate -> check the match exists -> add to the Redis Stream `match_updates` (bus.py) -> answer 202.
202 means "validated and queued", NOT "already visible": the consumer (Member 4) applies it a moment later.
"""
import uuid

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from . import cache
from . import services as svc
from .utils import (API, EVENT_TYPES, SCORE_RE, ApiError, BusError, fmt_z, is_bigint, is_text, now_z, parse_time,
                    read_json)

router = APIRouter()

NEEDS_TEAM = ("GOAL", "YELLOW_CARD", "RED_CARD")      # these events must say which team
NEEDS_PLAYER = ("GOAL", "YELLOW_CARD", "RED_CARD")    # ...and which player
RED_REASONS = ("STRAIGHT_RED", "SECOND_YELLOW")
STATUS_OF_CODE = {"MATCH_NOT_FOUND": 404}             # every other event error is 422
MAX_BATCH = 5000


class BadEvent(Exception):
    def __init__(self, code, message=""):
        super().__init__(message or code)
        self.code = code
        self.message = message or code


def int_field(value):
    return isinstance(value, int) and not isinstance(value, bool)


def validate(raw):
    """Check the fields of one event and fill in the missing ones (seq may stay None). Raises BadEvent(code).
    It does not touch Redis, so the consumer uses it too."""
    if not isinstance(raw, dict):
        raise BadEvent("INVALID_EVENT", "event must be an object")

    match_id = raw.get("match_id")
    if not is_bigint(match_id):
        raise BadEvent("INVALID_EVENT", "match_id must be a positive integer")

    event_type = raw.get("type")
    if event_type is None:
        event_type = "SCORE_UPDATE"                      # old messages had no type
    if event_type not in EVENT_TYPES:
        raise BadEvent("INVALID_EVENT", "type must be one of " + ", ".join(EVENT_TYPES))

    score = raw.get("score")
    if not isinstance(score, str) or not SCORE_RE.fullmatch(score):
        raise BadEvent("INVALID_SCORE", 'score must look like "3-1"')

    minute = raw.get("minute")
    if not int_field(minute) or not 0 <= minute <= 150:
        raise BadEvent("INVALID_MINUTE", "minute must be an integer 0-150")

    seq = raw.get("seq")
    if seq is not None and not is_bigint(seq, 1):
        raise BadEvent("INVALID_SEQ", "seq must be an integer >= 1")

    team = raw.get("team")
    if event_type in NEEDS_TEAM and team not in ("home", "away"):
        raise BadEvent("INVALID_TEAM", 'team must be "home" or "away"')
    if team is not None and team not in ("home", "away"):
        raise BadEvent("INVALID_TEAM", 'team must be "home" or "away"')

    player = raw.get("player")
    if isinstance(player, str):
        player = player.strip() or None
    if player is None and event_type in NEEDS_PLAYER:
        raise BadEvent("INVALID_EVENT", "player is required (1-80 characters)")
    if player is not None and not is_text(player, 80):     # checked for EVERY type: the column is VARCHAR(80)
        raise BadEvent("INVALID_EVENT", "player must be a string of 1-80 characters")

    reason = raw.get("reason")
    if reason is not None and reason not in RED_REASONS:
        raise BadEvent("INVALID_EVENT", "reason must be STRAIGHT_RED or SECOND_YELLOW")

    event_id = raw.get("event_id")
    if event_id is None:
        event_id = str(uuid.uuid4())
    elif not is_text(event_id, 64):
        raise BadEvent("INVALID_EVENT", "event_id must be a string up to 64 characters")

    if raw.get("ts") is None:
        ts = now_z()
    else:
        try:
            ts = fmt_z(parse_time(raw["ts"]))
        except ValueError:
            raise BadEvent("INVALID_EVENT", "ts must be an ISO 8601 time")

    return {
        "event_id": event_id, "match_id": match_id, "seq": seq, "type": event_type, "minute": minute,
        "score": score, "team": team, "player": player, "reason": reason, "ts": ts,
    }


def arrival_seq(match_id):
    """seq for an event that has none: the arrival order, always newer than what was already applied."""
    key = f"match:{match_id}:arrival"
    seq = svc.redis.incr(key)
    last = int(svc.redis.hget(cache.match_key(match_id), "last_seq") or 0)
    if seq <= last:
        seq = svc.redis.incrby(key, last - seq + 1)
    return seq


def prepare(raw, known):
    """validate() + check that the match exists + give a seq.
    `known` is a dict match_id -> bool, so a batch asks Redis only once per match."""
    event = validate(raw)
    match_id = event["match_id"]
    if match_id not in known:
        known[match_id] = cache.is_known(match_id)
    if not known[match_id]:
        raise BadEvent("MATCH_NOT_FOUND", "match not found")

    if event["seq"] is None:
        event["seq"] = arrival_seq(match_id)
    return event


def publish(events):
    """Add validated events to the Redis Stream. A queue problem becomes 503 UNAVAILABLE."""
    if not events:
        return
    try:
        svc.bus.publish(events)
    except BusError as e:
        raise ApiError(503, "UNAVAILABLE", f"the event queue is not reachable: {e}")
    cache.bump_received(len(events))


# ---------------------------------------------------------------- handlers (called by the routes and by the tests)
def handle_one(body):
    """Route 6. `body` = the parsed JSON object."""
    try:
        event = prepare(body, {})
    except BadEvent as e:
        cache.bump(events_rejected=1)
        raise ApiError(STATUS_OF_CODE.get(e.code, 422), e.code, e.message)
    publish([event])
    return {"status": "accepted"}


def handle_batch(body):
    """Route 7."""
    items = body.get("events")
    if not isinstance(items, list):
        raise ApiError(400, "INVALID_BODY", "'events' must be a list")
    if len(items) > MAX_BATCH:
        raise ApiError(413, "BATCH_TOO_LARGE", f"maximum {MAX_BATCH} events per request")

    good, errors, known = [], [], {}
    for index, raw in enumerate(items):
        try:
            good.append(prepare(raw, known))
        except BadEvent as e:
            errors.append({"index": index, "code": e.code})

    publish(good)                       # valid events are published even if others were rejected
    cache.bump(events_rejected=len(errors))
    return {"status": "accepted", "accepted": len(good), "rejected": len(errors), "errors": errors[:10]}


# ---------------------------------------------------------------- FastAPI routes (thin)
@router.post(API + "/events")
async def ingest_one(request: Request):
    body = await read_json(request)
    return JSONResponse(await run_in_threadpool(handle_one, body), status_code=202)


@router.post(API + "/events/batch")
async def ingest_batch(request: Request):
    body = await read_json(request)
    return JSONResponse(await run_in_threadpool(handle_batch, body), status_code=202)
