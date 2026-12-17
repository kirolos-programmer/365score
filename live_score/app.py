"""Live Score API - the FastAPI app factory.   (Owner: Member 1)"""
import importlib
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import cache, pg, services
from .utils import ApiError, BusError

# if one of these breaks, the answer is 503 UNAVAILABLE
UNAVAILABLE = (cache.RedisError, pg.DbError, BusError)


def error_json(status, code, message):
    """Every error has the same JSON format: {status: "error", code, message}."""
    return JSONResponse({"status": "error", "code": code, "message": message}, status_code=status)


def count_request():
    """A dependency that runs for every request: counts it for GET /stats."""
    try:
        services.redis.hincrby(cache.STATS_KEY, "requests", 1)
    except Exception:
        pass  # counting must never break a request


def create_app(config=None):
    config = config or {}

    @asynccontextmanager
    async def lifespan(app):
        if not config.get("NO_CONNECT"):          # the tests put fake services in `services` first
            await run_in_threadpool(services.connect_all)
            await run_in_threadpool(cache.warm)
        yield

    app = FastAPI(title="Live Score API", version="1", lifespan=lifespan, dependencies=[Depends(count_request)])

    # ---- routers (each member owns some of them).
    # A part that is not merged into the repo yet is simply skipped, so the app runs at every stage.
    for name in ("matches", "ingest", "scores", "stats", "live"):
        try:
            module = importlib.import_module("." + name, __package__)
        except ModuleNotFoundError as e:
            if e.name == f"{__package__}.{name}":
                continue
            raise
        app.include_router(module.router)

    # ---- errors
    @app.exception_handler(ApiError)
    async def handle_api_error(request, e):
        return error_json(e.status, e.code, e.message)

    async def handle_unavailable(request, e):
        return error_json(503, "UNAVAILABLE", "Redis or the database is not reachable")

    for exc_class in UNAVAILABLE:
        app.add_exception_handler(exc_class, handle_unavailable)

    @app.exception_handler(RequestValidationError)
    async def handle_bad_input(request, e):         # e.g. /matches/abc
        return error_json(400, "VALIDATION_ERROR", "invalid value in the URL")

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_error(request, e):
        codes = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}
        return error_json(e.status_code, codes.get(e.status_code, "ERROR"), str(e.detail))

    @app.exception_handler(Exception)
    async def handle_unexpected(request, e):
        return error_json(500, "INTERNAL_ERROR", "something went wrong")

    return app
