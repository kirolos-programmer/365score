"""BONUS: a live scoreboard page + a live stream (SSE).   (Owner: Member 5)

These two routes are NOT in the reference contract; they are extras.
  GET /                  the scoreboard page (like the 365Scores app)
  GET /api/v1/stream     Server-Sent Events: one `match` event every time a match changes
The consumer (and POST /matches) PUBLISH the match id on the Redis channel `match_changes` (Lab 7: Pub/Sub);
this route SUBSCRIBES to it.
"""
import json
import time
from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import FileResponse, StreamingResponse

from . import cache
from . import services as svc
from .utils import API

router = APIRouter()
PAGE = Path(__file__).resolve().parent.parent / "templates" / "dashboard.html"


def event_stream(max_seconds=0.0):
    """A generator of SSE text. max_seconds > 0 stops it after that long (only used by the tests)."""
    pubsub = svc.redis.pubsub()
    pubsub.subscribe(cache.CHANNEL)
    started = last_ping = time.time()
    try:
        yield ": connected\n\n"
        while True:
            message = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message:
                match_id = int(message["data"])
                h = cache.read_hash(match_id)
                if h:
                    yield f"event: match\ndata: {json.dumps(cache.match_view(match_id, h))}\n\n"
            now = time.time()
            if now - last_ping >= 15:                  # keeps the connection alive
                last_ping = now
                yield ": ping\n\n"
            if max_seconds and now - started > max_seconds:
                return
    finally:
        pubsub.close()


@router.get("/")
async def scoreboard():
    return FileResponse(PAGE, media_type="text/html")


@router.get(API + "/stream")
async def stream(request: Request):
    try:
        max_seconds = float(request.query_params.get("max_seconds", 0))
    except ValueError:
        max_seconds = 0.0
    return StreamingResponse(event_stream(max_seconds), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
