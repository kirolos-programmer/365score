"""Tests for the Redis Stream producer (bus.py).   (Owner: Member 3)"""
import json
import unittest

from live_score import config
from live_score import services as svc
from live_score.bus import StreamBus
from live_score.utils import BusError

from .fakes import FakeRedis
from .helpers import event


class BusTests(unittest.TestCase):
    def setUp(self):
        svc.redis = FakeRedis()
        self.bus = StreamBus(svc.redis, config.STREAM, config.CONSUMER_GROUP, 1000)
        self.bus.ensure_group()

    def test_ensure_group_can_run_twice(self):
        self.bus.ensure_group()                             # BUSYGROUP is not an error

    def test_publish_adds_to_the_stream(self):
        self.bus.publish([event(seq=1), event(seq=2, score="2-0")])
        entries = svc.redis.streams[config.STREAM]
        self.assertEqual(len(entries), 2)
        self.assertEqual(json.loads(entries[1][1]["data"])["seq"], 2)

    def test_publish_error_becomes_bus_error(self):
        class Broken(FakeRedis):
            def pipeline(self, transaction=True):
                raise ConnectionError("redis is down")

        with self.assertRaises(BusError):
            StreamBus(Broken(), config.STREAM, config.CONSUMER_GROUP, 1000).publish([event()])

    def test_ping_error_becomes_bus_error(self):
        class Down:
            def ping(self):
                raise ConnectionError("down")

        with self.assertRaises(BusError):
            StreamBus(Down(), config.STREAM, config.CONSUMER_GROUP, 1000).ping()
