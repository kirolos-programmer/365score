"""Live Score API - app factory.   (Owner: Member 1)"""
import importlib

from flask import Flask, jsonify
from werkzeug.exceptions import HTTPException

from . import cache, pg, services
from .utils import ApiError, BusError

# if one of these breaks, the answer is 503 UNAVAILABLE
UNAVAILABLE = (cache.RedisError, pg.DbError, BusError)


def create_app(config=None):
    config = config or {}
    app = Flask(__name__, template_folder="../templates")
    app.config["MAX_CONTENT_LENGTH"] = 20 * 1024 * 1024  # 20 MB body limit
    app.json.sort_keys = False

    if not config.get("NO_CONNECT"):          # the tests put fake services in `services` first
        services.connect_all()
        cache.warm()

    # ---- blueprints (each member owns some of them).
    # A part that is not merged into the repo yet is simply skipped, so the app runs at every stage.
    for name in ("matches", "ingest", "scores", "stats", "live"):
        try:
            module = importlib.import_module("." + name, __name__)
        except ModuleNotFoundError as e:
            if e.name == f"{__name__}.{name}":
                continue
            raise
        app.register_blueprint(module.bp)

    @app.before_request
    def count_request():
        try:
            services.redis.hincrby(cache.STATS_KEY, "requests", 1)
        except Exception:
            pass  # counting must never break a request

    # ---- errors: always the same JSON format
    def error_json(status, code, message):
        response = jsonify({"status": "error", "code": code, "message": message})
        response.status_code = status
        return response

    @app.errorhandler(ApiError)
    def handle_api_error(e):
        return error_json(e.status, e.code, e.message)

    @app.errorhandler(HTTPException)
    def handle_http_error(e):
        codes = {400: "VALIDATION_ERROR", 404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED", 413: "BATCH_TOO_LARGE"}
        return error_json(e.code, codes.get(e.code, "ERROR"), e.description)

    @app.errorhandler(Exception)
    def handle_unexpected(e):
        if isinstance(e, UNAVAILABLE):
            app.logger.warning("service unavailable: %s", e)
            return error_json(503, "UNAVAILABLE", "Kafka, Redis or the database is not reachable")
        app.logger.exception("unexpected error")
        return error_json(500, "INTERNAL_ERROR", "something went wrong")

    return app
