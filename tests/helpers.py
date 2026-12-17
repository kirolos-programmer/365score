"""Shared test helpers.   (Owner: Member 1)"""
import importlib
import json
import re
import unittest
from urllib.parse import parse_qsl

from live_score import services as svc
from live_score.app import UNAVAILABLE, count_request
from live_score.utils import ApiError, parse_json

from .fakes import FakeBus, FakeRedis, MemoryStore

API = "/api/v1"


def load(name):
    """A route module, or None when its owner has not merged it yet (so every member's tests run alone)."""
    try:
        return importlib.import_module("live_score." + name)
    except ModuleNotFoundError as e:
        if e.name == "live_score." + name:
            return None
        raise


MODULES = {name: load(name) for name in ("matches", "ingest", "scores", "stats", "live")}


class Response:
    """What the tests look at: status_code, get_json(), data, mimetype, get_data()."""

    def __init__(self, status_code, body=None, mimetype="application/json", text=None):
        self.status_code, self.body, self.mimetype, self.text = status_code, body, mimetype, text

    def get_json(self):
        return self.body

    def get_data(self, as_text=False):
        return self.text if as_text else self.text.encode()

    @property
    def data(self):
        return self.text.encode()


class Client:
    """Calls the same handler functions the FastAPI routes call, so the tests need no web server.

    Every route in matches.py / ingest.py / scores.py / stats.py is a thin wrapper around a handle_* function:
    the wrapper reads the request, the handler does the work. Here we do the "reading" ourselves.
    (The wrappers are checked with scripts/smoke_test.py against the real running server.)
    """

    ROUTES = [      # method, pattern, success status, module, what to call
        ("POST", r"/api/v1/matches", 201, "matches", lambda m, b, q, x: m.handle_create(b)),
        ("GET", r"/api/v1/matches", 200, "matches", lambda m, b, q, x: m.handle_list(q)),
        ("GET", r"/api/v1/matches/(-?\d+)", 200, "matches", lambda m, b, q, x: m.handle_get(int(x[0]))),
        ("GET", r"/api/v1/matches/(-?\d+)/score", 200, "scores", lambda m, b, q, x: m.handle_score(int(x[0]))),
        ("GET", r"/api/v1/matches/(-?\d+)/events", 200, "scores", lambda m, b, q, x: m.handle_timeline(int(x[0]), q)),
        ("POST", r"/api/v1/events", 202, "ingest", lambda m, b, q, x: m.handle_one(b)),
        ("POST", r"/api/v1/events/batch", 202, "ingest", lambda m, b, q, x: m.handle_batch(b)),
        ("GET", r"/api/v1/health", 200, "matches", lambda m, b, q, x: m.handle_health()),
        ("GET", r"/api/v1/stats", 200, "stats", lambda m, b, q, x: m.handle_stats()),
    ]

    def request(self, method, path, json_body=None, data=None):
        url, _, query = path.partition("?")
        params = dict(parse_qsl(query))
        count_request()                                    # the dependency that runs for every request
        live = MODULES["live"]
        if live and method == "GET" and url == "/":
            return Response(200, text=live.PAGE.read_text(encoding="utf-8"), mimetype="text/html")
        if live and method == "GET" and url == API + "/stream":
            text = "".join(live.event_stream(float(params.get("max_seconds", 0))))
            return Response(200, text=text, mimetype="text/event-stream")
        for route_method, pattern, status, module_name, handler in self.ROUTES:
            found = re.fullmatch(pattern, url)
            if route_method == method and found and MODULES[module_name]:
                try:
                    body = None
                    if method == "POST":                   # the same parsing the routes do (read_json)
                        raw = data.encode() if data is not None else json.dumps(json_body).encode()
                        body = parse_json(raw)
                    return Response(status, handler(MODULES[module_name], body, params, found.groups()))
                except ApiError as e:
                    return Response(e.status, {"status": "error", "code": e.code, "message": e.message})
                except UNAVAILABLE:
                    return Response(503, {"status": "error", "code": "UNAVAILABLE",
                                          "message": "Redis or the database is not reachable"})
        return Response(404, {"status": "error", "code": "NOT_FOUND", "message": "Not Found"})

    def get(self, path):
        return self.request("GET", path)

    def post(self, path, json=None, data=None, content_type=None):
        return self.request("POST", path, json_body=json, data=data)


def make_client():
    svc.redis, svc.db, svc.bus = FakeRedis(), MemoryStore(), FakeBus()
    return Client()


def match_body(match_id=1, **changes):
    body = {"match_id": match_id, "home_team": "Barcelona", "away_team": "Real Madrid",
            "start_time": "2025-02-01T20:00:00"}
    body.update(changes)
    return body


def event(match_id=1, seq=1, type="GOAL", score="1-0", minute=10, **changes):
    """One event. GOAL and cards get a team and a player automatically."""
    body = {"event_id": f"e-{match_id}-{seq}", "match_id": match_id, "seq": seq, "type": type,
            "score": score, "minute": minute}
    if type in ("GOAL", "YELLOW_CARD", "RED_CARD"):
        body.update({"team": "home", "player": "R. Silva"})
    body.update(changes)
    return body


def run_consumer():
    """What the consumer process does: apply what the queue holds, then write the snapshots."""
    from live_score import consumer

    counts = consumer.process_batch(svc.bus.take())
    consumer.flush_snapshots()
    return counts


class ApiTestCase(unittest.TestCase):
    def setUp(self):
        self.client = make_client()

    def post(self, path, body=None):
        return self.client.post(API + path, json=body)

    def get(self, path):
        return self.client.get(API + path)

    def create_match(self, match_id=1, **changes):
        r = self.post("/matches", match_body(match_id, **changes))
        self.assertEqual(r.status_code, 201, r.get_json())

    def send(self, *events):
        """Send events with the batch route, then let the consumer apply them."""
        r = self.post("/events/batch", {"events": list(events)})
        self.assertEqual(r.status_code, 202, r.get_json())
        run_consumer()
        return r.get_json()
