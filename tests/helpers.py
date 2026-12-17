"""Shared test helpers.   (Owner: Member 1)"""
import unittest

from live_score import create_app
from live_score import services as svc

from .fakes import FakeBus, FakeRedis, MemoryStore

API = "/api/v1"


def make_client():
    svc.redis, svc.db, svc.bus = FakeRedis(), MemoryStore(), FakeBus()
    return create_app({"NO_CONNECT": True, "TESTING": True}).test_client()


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
    """What the consumer process does: apply what Kafka holds, then write the snapshots."""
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
