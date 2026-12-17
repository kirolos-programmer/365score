"""Tests for routes 6 and 7.   (Owner: Member 3)"""
from live_score import services as svc

from .helpers import ApiTestCase, event


class IngestTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.create_match(1)

    def test_one_event_is_published_to_the_queue(self):
        r = self.post("/events", event())
        self.assertEqual((r.status_code, r.get_json()), (202, {"status": "accepted"}))
        self.assertEqual(len(svc.bus.sent), 1)
        self.assertEqual(svc.bus.sent[0]["match_id"], 1)

    def test_legacy_minimal_body_is_a_score_update(self):
        r = self.post("/events", {"match_id": 1, "score": "3-1", "minute": 86})
        self.assertEqual(r.status_code, 202)
        sent = svc.bus.sent[0]
        self.assertEqual((sent["type"], sent["seq"]), ("SCORE_UPDATE", 1))     # seq from the arrival order

    def test_arrival_order_seq_grows_per_match(self):
        self.create_match(2)
        for match_id in (1, 1, 2, 1):
            self.post("/events", {"match_id": match_id, "score": "0-0", "minute": 1})
        self.assertEqual([(e["match_id"], e["seq"]) for e in svc.bus.sent], [(1, 1), (1, 2), (2, 1), (1, 3)])

    def test_unknown_match(self):
        r = self.post("/events", event(match_id=99))
        self.assertEqual((r.status_code, r.get_json()["code"]), (404, "MATCH_NOT_FOUND"))
        self.assertEqual(svc.bus.sent, [])

    def test_validation_codes(self):
        cases = [
            (event(score="3:1"), "INVALID_SCORE"),
            (event(score=31), "INVALID_SCORE"),
            (event(minute=151), "INVALID_MINUTE"),
            (event(minute="10"), "INVALID_MINUTE"),
            (event(minute=-1), "INVALID_MINUTE"),
            (event(seq=0), "INVALID_SEQ"),
            (event(seq="1"), "INVALID_SEQ"),
            (event(team="middle"), "INVALID_TEAM"),
            (event(team=None), "INVALID_TEAM"),                      # a goal needs a team
            (event(type="DANCE"), "INVALID_EVENT"),
            (event(player=None), "INVALID_EVENT"),                   # a goal needs a player
            (event(type="RED_CARD", reason="BAD"), "INVALID_EVENT"),
            ({"score": "1-0", "minute": 1}, "INVALID_EVENT"),        # no match_id
        ]
        for body, code in cases:
            r = self.post("/events", body)
            self.assertEqual((r.status_code, r.get_json()["code"]), (422, code), body)
        self.assertEqual(svc.bus.sent, [])

    def test_json_errors(self):
        r = self.client.post("/api/v1/events", data="nope", content_type="application/json")
        self.assertEqual((r.status_code, r.get_json()["code"]), (400, "INVALID_JSON"))
        self.assertEqual(self.post("/events", [1]).get_json()["code"], "INVALID_BODY")

    def test_kickoff_does_not_need_team_or_player(self):
        r = self.post("/events", event(type="KICKOFF", score="0-0", minute=0))
        self.assertEqual(r.status_code, 202)

    def test_batch_partial_accept(self):
        events = [event(seq=1), event(seq=2, score="x"), event(match_id=99, seq=3), event(seq=4)]
        r = self.post("/events/batch", {"events": events})
        self.assertEqual(r.status_code, 202)
        data = r.get_json()
        self.assertEqual((data["accepted"], data["rejected"]), (2, 2))
        self.assertEqual(data["errors"], [{"index": 1, "code": "INVALID_SCORE"},
                                          {"index": 2, "code": "MATCH_NOT_FOUND"}])
        self.assertEqual([e["seq"] for e in svc.bus.sent], [1, 4])       # the valid ones were published

    def test_batch_lists_only_first_10_errors(self):
        data = self.post("/events/batch", {"events": [event(score="bad")] * 15}).get_json()
        self.assertEqual((data["rejected"], len(data["errors"])), (15, 10))

    def test_batch_limits(self):
        r = self.post("/events/batch", {"events": [{}] * 5001})
        self.assertEqual((r.status_code, r.get_json()["code"]), (413, "BATCH_TOO_LARGE"))
        self.assertEqual(self.post("/events/batch", {"events": "x"}).get_json()["code"], "INVALID_BODY")
        self.assertEqual(self.post("/events/batch", {"events": []}).get_json()["accepted"], 0)

    def test_queue_down_gives_503_and_counts_nothing(self):
        svc.bus.down = True
        r = self.post("/events", event())
        self.assertEqual((r.status_code, r.get_json()["code"]), (503, "UNAVAILABLE"))
        r = self.post("/events/batch", {"events": [event()]})
        self.assertEqual(r.status_code, 503)
        self.assertEqual(svc.redis.hget("stats", "events_received"), None)

    def test_values_the_database_cannot_store_are_rejected(self):
        cases = [(event(score="1-0\n"), "INVALID_SCORE"),
                 (event(type="KICKOFF", player="x" * 81), "INVALID_EVENT"),
                 (event(seq=2 ** 63), "INVALID_SEQ"),
                 (event(event_id="a\x00b"), "INVALID_EVENT"),
                 (event(ts="0001-01-01T00:00:00+02:00"), "INVALID_EVENT")]
        for body, code in cases:
            self.assertEqual(self.post("/events", body).get_json()["code"], code, body)
        self.assertEqual(svc.bus.sent, [])
