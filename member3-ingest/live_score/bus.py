"""The event queue: a Redis Stream called `match_updates`.   (Owner: Member 3)

Lab 7 ("Streams and consumer groups", "Pub/Sub versus Streams"): a stream keeps every message until it is
acknowledged, so no event is lost if the consumer is down. The API only ADDS to the stream (XADD);
the consumer reads it as a member of the group `score-consumer` (XREADGROUP) and confirms each batch (XACK).
"""
import json

from .utils import BusError


class StreamBus:
    def __init__(self, redis, stream, group, maxlen):
        self.redis = redis
        self.stream = stream
        self.group = group
        self.maxlen = maxlen

    def ensure_group(self):
        """Create the stream and the consumer group if they do not exist yet."""
        try:
            self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except Exception as e:
            if "BUSYGROUP" not in str(e):          # BUSYGROUP = the group already exists: fine
                raise

    def ping(self):
        try:
            self.redis.ping()
        except Exception as e:
            raise BusError(str(e))

    def publish(self, events):
        """Add the events to the stream in ONE round trip (a pipeline, Lab 7). Raises BusError on failure."""
        try:
            pipe = self.redis.pipeline(transaction=False)
            for event in events:
                pipe.xadd(self.stream, {"data": json.dumps(event)}, maxlen=self.maxlen, approximate=True)
            pipe.execute()
        except Exception as e:
            raise BusError(str(e))
