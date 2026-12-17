"""Tests for routes 1, 2, 3, 8.   (Owner: Member 2)"""
from live_score import services as svc
from live_score.cache import match_key

from .helpers import ApiTestCase, match_body


class MatchTests(ApiTestCase):
    def test_create_and_get(self):
        r = self.post("/matches", match_body(1001))
        self.assertEqual((r.status_code, r.get_json()), (201, {"status": "created", "match_id": 1001}))
        m = self.get("/matches/1001").get_json()
        self.assertEqual((m["score"], m["minute"], m["status"]), ("0-0", 0, "SCHEDULED"))
        self.assertEqual(m["start_time"], "2025-02-01T20:00:00")
        self.assertEqual(m["cards"], {"home": {"yellow": 0, "red": 0}, "away": {"yellow": 0, "red": 0}})
        self.assertTrue(m["updated_at"].endswith("Z"))

    def test_the_match_is_in_postgres_and_in_redis(self):
        self.create_match(1)
        self.assertIsNotNone(svc.db.get_match(1))
        self.assertEqual(svc.redis.hget(match_key(1), "home_team"), "Barcelona")
        self.assertTrue(svc.redis.sismember("matches:ids", 1))

    def test_start_time_with_timezone_is_converted_to_utc(self):
        self.create_match(1, start_time="2025-02-01T22:00:00+02:00")
        self.assertEqual(self.get("/matches/1").get_json()["start_time"], "2025-02-01T20:00:00")

    def test_duplicate_id(self):
        self.create_match(1)
        r = self.post("/matches", match_body(1))
        self.assertEqual((r.status_code, r.get_json()["code"]), (409, "MATCH_ALREADY_EXISTS"))

    def test_validation(self):
        for bad in ({**match_body(1), "match_id": "x"}, match_body(1, home_team=""), match_body(1, start_time="soon")):
            r = self.post("/matches", bad)
            self.assertEqual((r.status_code, r.get_json()["code"]), (400, "VALIDATION_ERROR"))
        r = self.client.post("/api/v1/matches", data="{oops", content_type="application/json")
        self.assertEqual((r.status_code, r.get_json()["code"]), (400, "INVALID_JSON"))
        self.assertEqual(self.post("/matches", [1]).get_json()["code"], "INVALID_BODY")

    def test_unknown_match(self):
        r = self.get("/matches/999")
        self.assertEqual((r.status_code, r.get_json()["code"]), (404, "MATCH_NOT_FOUND"))

    def test_list_pagination_and_sorting(self):
        for i in (3, 1, 2):
            self.create_match(i)
        r = self.get("/matches?limit=2&offset=1").get_json()
        self.assertEqual((r["total"], r["limit"], r["offset"]), (3, 2, 1))
        self.assertEqual([m["match_id"] for m in r["matches"]], [2, 3])
        self.assertEqual(self.get("/matches?limit=0").status_code, 400)
        self.assertEqual(self.get("/matches?status=bogus").status_code, 400)

    def test_list_status_filter(self):
        self.create_match(1)
        self.assertEqual(self.get("/matches?status=scheduled").get_json()["total"], 1)
        self.assertEqual(self.get("/matches?status=live").get_json()["total"], 0)
        self.assertEqual(self.get("/matches?status=finished").get_json()["total"], 0)

    def test_get_falls_back_to_postgres_when_redis_lost_the_key(self):
        self.create_match(1)
        svc.redis.delete(match_key(1))
        self.assertEqual(self.get("/matches/1").get_json()["home_team"], "Barcelona")
        self.assertTrue(svc.redis.exists(match_key(1)))          # and Redis was filled again

    def test_health_ok_and_503_when_a_service_is_down(self):
        self.assertEqual(self.get("/health").get_json()["status"], "ok")
        svc.bus.down = True
        r = self.get("/health")
        self.assertEqual((r.status_code, r.get_json()["code"]), (503, "UNAVAILABLE"))
        svc.bus.down = False
        svc.db.down = True
        self.assertEqual(self.get("/health").status_code, 503)

    def test_database_down_gives_503(self):
        svc.db.down = True
        r = self.post("/matches", match_body(1))
        self.assertEqual((r.status_code, r.get_json()["code"]), (503, "UNAVAILABLE"))

    def test_too_big_id_is_a_validation_error(self):
        r = self.post("/matches", match_body(10 ** 20))
        self.assertEqual((r.status_code, r.get_json()["code"]), (400, "VALIDATION_ERROR"))

    def test_finished_match_is_listed_after_redis_expired_it(self):
        self.create_match(1)
        svc.db.matches[1].update(status="FINISHED", status_seq=9)
        svc.redis.delete(match_key(1))
        self.assertEqual(self.get("/matches?status=finished").get_json()["total"], 1)
