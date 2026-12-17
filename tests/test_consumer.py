"""Tests for the processing rules and routes 4, 5.   (Owner: Member 4)"""
import random

from live_score import cache, consumer
from live_score import services as svc

from .helpers import ApiTestCase, event, run_consumer


def stat(name):
    return int(svc.redis.hget("stats", name) or 0)


class RuleTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.create_match(1)

    def match(self):
        return self.get("/matches/1").get_json()

    def test_kickoff_goal_half_time_full_time(self):
        self.send(event(seq=1, type="KICKOFF", score="0-0", minute=0))
        self.assertEqual(self.match()["status"], "LIVE")
        self.send(event(seq=2, score="1-0", minute=12))
        self.assertEqual((self.match()["score"], self.match()["minute"]), ("1-0", 12))
        self.send(event(seq=3, type="HALF_TIME", score="1-0", minute=45))
        self.assertEqual(self.match()["status"], "HALF_TIME")
        self.assertEqual(self.get("/matches?status=live").get_json()["total"], 1)   # half time counts as live
        self.send(event(seq=4, type="SECOND_HALF", score="1-0", minute=46))
        self.assertEqual(self.match()["status"], "LIVE")
        self.send(event(seq=5, type="FULL_TIME", score="1-0", minute=90))
        self.assertEqual(self.match()["status"], "FINISHED")
        self.assertEqual(self.get("/matches?status=finished").get_json()["total"], 1)
        self.assertEqual(self.get("/matches?status=live").get_json()["total"], 0)

    def test_finished_match_keys_get_a_24h_ttl(self):
        self.send(event(seq=5, type="FULL_TIME", score="1-0", minute=90))
        self.assertEqual(svc.redis.ttl["match:1"], 24 * 3600)

    def test_late_score_never_moves_the_match_backwards(self):
        self.send(event(seq=5, score="2-1", minute=60))
        self.send(event(seq=3, type="SCORE_UPDATE", score="1-0", minute=30))
        self.assertEqual((self.match()["score"], self.match()["minute"]), ("2-1", 60))

    def test_late_status_never_moves_backwards(self):
        self.send(event(seq=10, type="FULL_TIME", score="2-1", minute=90))
        self.send(event(seq=4, type="HALF_TIME", score="1-0", minute=45))
        self.assertEqual(self.match()["status"], "FINISHED")

    def test_same_event_id_is_applied_once(self):
        yellow = event(seq=2, type="YELLOW_CARD", score="0-0", minute=20)
        self.send(yellow, yellow, dict(yellow))
        self.assertEqual(self.match()["cards"]["home"], {"yellow": 1, "red": 0})
        self.assertEqual(stat("events_duplicate"), 2)
        self.assertEqual(len(self.get("/matches/1/events").get_json()["events"]), 1)

    def test_redelivery_after_a_crash_changes_nothing(self):
        batch = [event(seq=1, type="KICKOFF", score="0-0", minute=0), event(seq=2, type="YELLOW_CARD", score="0-0")]
        self.send(*batch)
        self.send(*batch)                                        # the same messages again
        self.assertEqual(self.match()["cards"]["home"]["yellow"], 1)
        self.assertEqual((stat("events_applied"), stat("events_duplicate")), (2, 2))

    def test_late_card_is_still_counted(self):
        self.send(event(seq=5, score="1-0", minute=50))
        self.send(event(seq=2, type="YELLOW_CARD", score="0-0", minute=10, team="away", player="K. Torres"))
        m = self.match()
        self.assertEqual(m["cards"]["away"]["yellow"], 1)         # counted (rule 3)
        self.assertEqual((m["score"], m["minute"]), ("1-0", 50))   # but the score did not move back

    def test_second_yellow_is_one_yellow_and_one_red(self):
        self.send(event(seq=1, type="YELLOW_CARD", score="0-0", minute=10, team="away", player="K. Torres"))
        self.send(event(seq=2, type="RED_CARD", score="0-0", minute=30, team="away", player="K. Torres",
                        reason="SECOND_YELLOW"))
        self.assertEqual(self.match()["cards"]["away"], {"yellow": 2, "red": 1})
        self.send(event(seq=3, type="RED_CARD", score="0-0", minute=40, team="home", reason="STRAIGHT_RED"))
        self.assertEqual(self.match()["cards"]["home"], {"yellow": 0, "red": 1})

    def test_score_update_is_not_in_the_timeline(self):
        self.send({"match_id": 1, "score": "1-0", "minute": 5, "seq": 1})
        self.assertEqual(self.match()["score"], "1-0")
        self.assertEqual(self.get("/matches/1/events").get_json()["events"], [])
        self.assertEqual(svc.db.events, {})

    def test_events_without_seq_use_arrival_order(self):
        self.post("/events", {"match_id": 1, "score": "1-0", "minute": 10})
        self.post("/events", {"match_id": 1, "score": "2-0", "minute": 20})
        run_consumer()
        self.assertEqual(self.match()["score"], "2-0")

    def test_counters_add_up(self):
        self.send(event(seq=5, score="1-0", minute=50))
        self.send(event(seq=3, type="SCORE_UPDATE", score="0-0", minute=1))     # stale
        self.send(event(seq=5, score="1-0", minute=50))                         # duplicate
        self.assertEqual((stat("events_applied"), stat("events_stale"), stat("events_duplicate")), (1, 1, 1))
        self.assertEqual(stat("events_received"), 3)

    def test_event_of_a_match_redis_does_not_know_is_not_lost_or_crashing(self):
        counts = consumer.process_batch([event(match_id=77, seq=1)])
        self.assertEqual(counts, {"applied": 0, "duplicate": 0, "stale": 0})
        self.assertEqual(stat("events_rejected"), 1)

    def test_shuffled_full_match_ends_in_the_right_state(self):
        events = [event(seq=1, type="KICKOFF", score="0-0", minute=0),
                  event(seq=2, score="1-0", minute=10),
                  event(seq=3, type="YELLOW_CARD", score="1-0", minute=20, team="away", player="A"),
                  event(seq=4, score="1-1", minute=30, team="away", player="B"),
                  event(seq=5, type="RED_CARD", score="1-1", minute=35, team="home", player="C", reason="STRAIGHT_RED"),
                  event(seq=6, type="HALF_TIME", score="1-1", minute=45),
                  event(seq=7, type="SECOND_HALF", score="1-1", minute=46),
                  event(seq=8, score="2-1", minute=70),
                  event(seq=9, type="FULL_TIME", score="2-1", minute=90)]
        for seed in range(5):
            random.Random(seed).shuffle(events)
            self.setUp()                                         # fresh fakes (setUp creates match 1)
            self.send(*events)
            m = self.match()
            self.assertEqual((m["score"], m["minute"], m["status"]), ("2-1", 90, "FINISHED"), seed)
            self.assertEqual(m["cards"], {"home": {"yellow": 0, "red": 1}, "away": {"yellow": 1, "red": 0}})


class StorageTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.create_match(1)

    def test_timeline_events_are_stored_in_postgres(self):
        self.send(event(seq=1, type="KICKOFF", score="0-0", minute=0), event(seq=2, score="1-0"),
                  {"match_id": 1, "score": "1-0", "minute": 5, "seq": 3})
        self.assertEqual(sorted(svc.db.events), ["e-1-1", "e-1-2"])          # not the SCORE_UPDATE

    def test_snapshot_is_written_to_postgres(self):
        self.send(event(seq=1, type="KICKOFF", score="0-0", minute=0),
                  event(seq=2, type="YELLOW_CARD", score="0-0", minute=3, team="away", player="A"),
                  event(seq=3, score="1-0", minute=12))
        row = svc.db.get_match(1)
        self.assertEqual((row["score"], row["minute"], row["status"], row["yellow_away"]), ("1-0", 12, "LIVE", 1))
        self.assertEqual((row["last_seq"], row["status_seq"]), (3, 1))

    def test_snapshots_are_only_written_for_changed_matches_and_once(self):
        self.send(event(seq=1, score="1-0", minute=5))
        self.assertEqual(consumer.dirty, set())
        svc.db.matches[1]["score"] = "changed behind our back"
        consumer.flush_snapshots()                                            # nothing is dirty: no write
        self.assertEqual(svc.db.get_match(1)["score"], "changed behind our back")

    def test_redis_lost_everything_then_state_comes_back_from_postgres(self):
        self.send(event(seq=1, type="KICKOFF", score="0-0", minute=0), event(seq=2, score="2-1", minute=60),
                  event(seq=3, type="YELLOW_CARD", score="2-1", minute=61, team="home", player="A"))
        svc.redis.hashes.clear(), svc.redis.sets.clear(), svc.redis.zsets.clear()    # like a Redis restart
        self.assertEqual(self.get("/matches/1/score").get_json()["score"], "2-1")    # read falls back to PostgreSQL
        cache.warm()
        m = self.get("/matches/1").get_json()
        self.assertEqual((m["status"], m["cards"]["home"]["yellow"]), ("LIVE", 1))
        self.assertEqual(self.get("/matches?status=live").get_json()["total"], 1)
        self.assertEqual(self.get("/matches/1/events").get_json()["events"][0]["type"], "KICKOFF")  # from PostgreSQL


class ScoreAndTimelineTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.create_match(1)

    def test_live_score_shape(self):
        self.send(event(seq=1, type="KICKOFF", score="0-0", minute=0), event(seq=2, score="2-1", minute=78))
        self.assertEqual(self.get("/matches/1/score").get_json(), {
            "match_id": 1, "home_team": "Barcelona", "away_team": "Real Madrid",
            "score": "2-1", "minute": 78, "status": "LIVE"})

    def test_cache_miss_falls_back_to_the_database_and_refills(self):
        self.send(event(seq=1, score="1-0", minute=5))
        svc.redis.delete("match:1")
        self.assertEqual(self.get("/matches/1/score").get_json()["score"], "1-0")
        self.assertTrue(svc.redis.exists("match:1"))

    def test_unknown_match(self):
        self.assertEqual(self.get("/matches/9/score").status_code, 404)
        self.assertEqual(self.get("/matches/9/events").get_json()["code"], "MATCH_NOT_FOUND")

    def test_timeline_order_fields_and_cursor(self):
        self.send(event(seq=14, score="1-0", minute=12),
                  event(seq=1, type="KICKOFF", score="0-0", minute=0),
                  event(seq=31, type="RED_CARD", score="1-0", minute=37, team="away", player="K. Torres",
                        reason="STRAIGHT_RED"))
        events = self.get("/matches/1/events").get_json()["events"]
        self.assertEqual([e["seq"] for e in events], [1, 14, 31])
        self.assertEqual(events[0], {"event_id": "e-1-1", "seq": 1, "type": "KICKOFF", "minute": 0,
                                     "score": "0-0", "ts": events[0]["ts"]})
        self.assertEqual(events[2]["reason"], "STRAIGHT_RED")
        self.assertEqual([e["seq"] for e in self.get("/matches/1/events?after_seq=1").get_json()["events"]], [14, 31])
        self.assertEqual(len(self.get("/matches/1/events?limit=1").get_json()["events"]), 1)
        self.assertEqual(self.get("/matches/1/events?limit=0").status_code, 400)


class RecoveryTests(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.create_match(1)

    def lose_redis(self):
        for data in (svc.redis.hashes, svc.redis.sets, svc.redis.zsets, svc.redis.strings):
            data.clear()

    def test_redelivery_after_redis_loss_does_not_count_a_card_twice(self):
        card = event(seq=1, type="YELLOW_CARD", score="0-0")
        self.send(card)
        self.lose_redis()
        self.send(card)
        self.assertEqual(self.get("/matches/1").get_json()["cards"]["home"]["yellow"], 1)

    def test_timeline_stays_complete_after_redis_loss(self):
        self.send(event(seq=1, type="KICKOFF", score="0-0", minute=0))
        self.lose_redis()
        self.send(event(seq=2))
        events = self.get("/matches/1/events").get_json()["events"]
        self.assertEqual([e["seq"] for e in events], [1, 2])

    def test_old_snapshot_is_completed_from_the_stored_events(self):
        self.post("/events", event(seq=1, score="1-0", minute=9))
        consumer.process_batch(svc.bus.take())              # crash: no snapshot written
        self.lose_redis()
        self.assertEqual(self.get("/matches/1/score").get_json()["score"], "1-0")

    def test_bad_queue_message_is_skipped(self):
        bad = event(seq=1, type="KICKOFF", player="x" * 100)
        consumer.process_batch([bad, {"hello": 1}, "text", event(seq=2)])
        self.assertEqual(stat("events_rejected"), 3)
        self.assertEqual(self.get("/matches/1/score").get_json()["score"], "1-0")

    def test_event_without_seq_is_newer_than_applied_ones(self):
        self.send(event(seq=50, score="1-0"))
        self.post("/events", {"match_id": 1, "score": "2-0", "minute": 20})
        run_consumer()
        self.assertEqual(self.get("/matches/1/score").get_json()["score"], "2-0")
