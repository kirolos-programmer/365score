"""Tests for route 9, the scoreboard and the live stream (bonus).   (Owner: Member 5)"""
import json
import threading
import time

from live_score import services as svc

from .helpers import ApiTestCase, event, run_consumer


class StatsTests(ApiTestCase):
    def test_stats_fields_and_counting(self):
        self.create_match(1)
        self.send(event(seq=1), event(seq=2, score="x"), event(seq=3, type="YELLOW_CARD", score="1-0"))
        s = self.get("/stats").get_json()
        for key in ("events_received", "events_applied", "events_duplicate", "events_stale", "events_rejected",
                    "events_per_sec", "requests", "matches", "uptime_sec"):
            self.assertIn(key, s)
        self.assertEqual((s["events_received"], s["events_applied"], s["events_rejected"]), (2, 2, 1))
        self.assertEqual(s["matches"], 1)
        self.assertEqual(s["requests"], 3)          # create match, batch, this stats call
        self.assertGreater(s["events_per_sec"], 0)          # 2 events in the last 5 seconds

    def test_nothing_is_lost(self):
        """received == applied + duplicate + stale once the consumer has everything."""
        self.create_match(1)
        self.send(event(seq=1), event(seq=1), event(seq=2, type="SCORE_UPDATE", score="2-0"),
                  event(seq=1, type="SCORE_UPDATE", score="0-0", event_id="other"))
        s = self.get("/stats").get_json()
        self.assertEqual(s["events_received"], s["events_applied"] + s["events_duplicate"] + s["events_stale"])

    def test_stats_start_at_zero(self):
        s = self.get("/stats").get_json()
        self.assertEqual((s["events_received"], s["matches"]), (0, 0))


class LiveTests(ApiTestCase):
    def test_scoreboard_page(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn(b"EventSource", r.data)

    def test_stream_sends_a_match_event_when_the_consumer_changes_something(self):
        self.create_match(1)
        self.post("/events", event(seq=1, score="1-0", minute=7))

        def later():
            time.sleep(0.4)
            run_consumer()                                  # publishes on the Redis channel

        threading.Thread(target=later).start()
        r = self.client.get("/api/v1/stream?max_seconds=1.5")
        self.assertEqual(r.mimetype, "text/event-stream")
        text = r.get_data(as_text=True)
        self.assertIn("event: match", text)
        data = json.loads([l for l in text.splitlines() if l.startswith("data: ")][-1][6:])
        self.assertEqual((data["match_id"], data["score"]), (1, "1-0"))
        self.assertIn("cards", data)

    def test_stream_announces_a_new_match(self):
        def later():
            time.sleep(0.4)
            self.post("/matches", {"match_id": 5, "home_team": "A", "away_team": "B", "start_time": "2025-01-01T10:00:00"})

        threading.Thread(target=later).start()
        text = self.client.get("/api/v1/stream?max_seconds=1.5").get_data(as_text=True)
        self.assertIn('"match_id": 5', text)
