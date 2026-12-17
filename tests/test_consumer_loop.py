"""Tests for the consumer loop on the Redis Stream (consumer.py: read, apply, acknowledge).   (Owner: Member 4)"""
import unittest

from live_score import cache, config, consumer, matches
from live_score import services as svc
from live_score.bus import StreamBus

from .fakes import FakeRedis, MemoryStore
from .helpers import event, match_body


class ConsumerLoopTests(unittest.TestCase):
    def setUp(self):
        svc.redis, svc.db = FakeRedis(), MemoryStore()
        svc.bus = StreamBus(svc.redis, config.STREAM, config.CONSUMER_GROUP, 1000)
        svc.bus.ensure_group()
        consumer.dirty.clear()
        matches.handle_create(match_body(1))

    def score(self):
        return svc.redis.hget(cache.match_key(1), "score")

    def test_consume_applies_and_acknowledges(self):
        svc.bus.publish([event(seq=1, score="1-0")])
        self.assertEqual(consumer.consume_once("c1"), 1)
        self.assertEqual(self.score(), "1-0")
        state = svc.redis.groups[(config.STREAM, config.CONSUMER_GROUP)]
        self.assertEqual(state["pending"]["c1"], [])        # acknowledged: nothing left unconfirmed
        self.assertEqual(consumer.consume_once("c1"), 0)    # the queue is empty now

    def test_unacknowledged_events_are_read_again_and_nothing_is_counted_twice(self):
        svc.bus.publish([event(seq=1, type="YELLOW_CARD", score="0-0")])
        # the consumer read the event and applied it, but crashed BEFORE the acknowledge
        response = svc.redis.xreadgroup(config.CONSUMER_GROUP, "c1", {config.STREAM: ">"}, count=10)
        events, _ = consumer.decode(response[0][1])
        consumer.process_batch(events)
        self.assertEqual(svc.redis.hget(cache.match_key(1), "yh"), "1")
        # restart: same name, pending=True -> the event is delivered again
        self.assertEqual(consumer.consume_once("c1", pending=True), 1)
        self.assertEqual(svc.redis.hget(cache.match_key(1), "yh"), "1")       # rule 2: still ONE yellow card
        self.assertEqual(consumer.consume_once("c1", pending=True), 0)        # and now it is acknowledged

    def test_a_broken_message_is_skipped_and_acknowledged(self):
        svc.redis.xadd(config.STREAM, {"data": "this is not json"})
        svc.redis.xadd(config.STREAM, {"other": "field"})
        svc.bus.publish([event(seq=1, score="1-0")])
        self.assertEqual(consumer.consume_once("c1"), 3)
        self.assertEqual(self.score(), "1-0")                                  # the good one still worked
        self.assertEqual(svc.redis.hget(cache.STATS_KEY, "events_rejected"), "2")
        self.assertEqual(consumer.consume_once("c1", pending=True), 0)
