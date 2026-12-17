"""Fake Redis / PostgreSQL / event queue so the tests run without the real services.   (Owner: Member 1)

They only copy the few commands the project uses. The real services are tested by running the whole
system (docker compose + the load test), not by these tests.
"""
import json
import queue

from live_score.utils import BusError, now_z


# ---------------------------------------------------------------- Redis
class FakePubSub:
    def __init__(self, redis):
        self.redis = redis
        self.q = queue.Queue()

    def subscribe(self, *channels):
        self.redis.subscribers.append(self)

    def get_message(self, ignore_subscribe_messages=True, timeout=0):
        try:
            return {"type": "message", "data": self.q.get(timeout=timeout)}
        except queue.Empty:
            return None

    def close(self):
        if self in self.redis.subscribers:
            self.redis.subscribers.remove(self)


class FakePipeline:
    """Queues commands until execute(); after watch() commands run immediately until multi() (like redis-py)."""

    def __init__(self, redis):
        self.redis = redis
        self.queue = []
        self.immediate = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.reset()

    def reset(self):
        self.queue, self.immediate = [], False

    def watch(self, *keys):
        self.immediate = True

    def unwatch(self):
        self.immediate = False

    def multi(self):
        self.immediate = False

    def execute(self):
        results = [getattr(self.redis, name)(*a, **kw) for name, a, kw in self.queue]
        self.reset()
        return results

    def __getattr__(self, name):
        command = getattr(self.redis, name)

        def call(*args, **kwargs):
            if self.immediate:
                return command(*args, **kwargs)
            self.queue.append((name, args, kwargs))
            return self

        return call


class FakeRedis:
    def __init__(self):
        self.hashes, self.sets, self.zsets, self.strings = {}, {}, {}, {}
        self.ttl = {}
        self.subscribers = []
        self.streams, self.groups = {}, {}          # streams: key -> [(id, fields)]; groups: (key, group) -> state

    def ping(self):
        return True

    # streams (Lab 7): only what the project uses
    def xgroup_create(self, key, group, id="0", mkstream=False):
        if (key, group) in self.groups:
            raise Exception("BUSYGROUP Consumer Group name already exists")
        self.streams.setdefault(key, [])
        self.groups[(key, group)] = {"next": 0, "pending": {}}
        return True

    def xadd(self, key, fields, maxlen=None, approximate=True):
        entries = self.streams.setdefault(key, [])
        entry_id = f"{len(entries) + 1}-0"
        entries.append((entry_id, dict(fields)))
        return entry_id

    def xreadgroup(self, group, consumer, streams, count=None, block=None):
        (key, start), = streams.items()
        state = self.groups[(key, group)]
        mine = state["pending"].setdefault(consumer, [])
        if start == "0":                                      # my unacknowledged messages
            return [[key, [e for e in self.streams[key] if e[0] in mine][:count]]]
        new = self.streams[key][state["next"]:][:count]       # ">" = messages nobody got yet
        state["next"] += len(new)
        mine.extend(e[0] for e in new)
        return [[key, new]] if new else []

    def xack(self, key, group, *ids):
        pending = self.groups[(key, group)]["pending"]
        done = 0
        for ids_of_consumer in pending.values():
            for entry_id in ids:
                if entry_id in ids_of_consumer:
                    ids_of_consumer.remove(entry_id)
                    done += 1
        return done

    def pipeline(self, transaction=True):
        return FakePipeline(self)

    def pubsub(self):
        return FakePubSub(self)

    def publish(self, channel, message):
        for sub in list(self.subscribers):
            sub.q.put(str(message))
        return len(self.subscribers)

    def exists(self, key):
        return int(any(key in d for d in (self.hashes, self.sets, self.zsets, self.strings)))

    def delete(self, *keys):
        for key in keys:
            for d in (self.hashes, self.sets, self.zsets, self.strings):
                d.pop(key, None)

    def expire(self, key, seconds):
        self.ttl[key] = seconds
        return True

    # strings
    def incrby(self, key, n=1):
        value = int(self.strings.get(key, 0)) + n
        self.strings[key] = str(value)
        return value

    def incr(self, key):
        return self.incrby(key, 1)

    def mget(self, keys):
        return [self.strings.get(k) for k in keys]

    # hashes
    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    def hset(self, key, field=None, value=None, mapping=None):
        h = self.hashes.setdefault(key, {})
        for k, v in (mapping or {}).items():
            h[k] = str(v)
        if field is not None:
            h[field] = str(value)
        return 1

    def hincrby(self, key, field, n=1):
        h = self.hashes.setdefault(key, {})
        h[field] = str(int(h.get(field, 0)) + n)
        return int(h[field])

    # sets
    def sadd(self, key, *values):
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.update(str(v) for v in values)
        return len(s) - before

    def srem(self, key, *values):
        s = self.sets.get(key, set())
        for v in values:
            s.discard(str(v))

    def sismember(self, key, value):
        return str(value) in self.sets.get(key, set())

    def smembers(self, key):
        return set(self.sets.get(key, set()))

    def scard(self, key):
        return len(self.sets.get(key, set()))

    # sorted sets
    def zadd(self, key, mapping):
        z = self.zsets.setdefault(key, {})
        for member, score in mapping.items():
            z[member] = score

    def zrangebyscore(self, key, low, high, start=None, num=None):
        def bound(text, default):
            if text in ("+inf", "-inf"):
                return default, False
            return (float(text[1:]), True) if str(text).startswith("(") else (float(text), False)

        lo, lo_excl = bound(low, float("-inf"))
        hi, hi_excl = bound(high, float("inf"))
        items = [(score, member) for member, score in self.zsets.get(key, {}).items()
                 if (score > lo if lo_excl else score >= lo) and (score < hi if hi_excl else score <= hi)]
        members = [m for _, m in sorted(items)]
        if start is not None:
            members = members[start:start + num]
        return members


# ---------------------------------------------------------------- PostgreSQL
class MemoryStore:
    """Same methods as pg.PgStore, but in memory."""

    def __init__(self):
        self.matches, self.events = {}, {}
        self.down = False

    def _check(self):
        if self.down:
            from live_score.pg import DbError
            raise DbError("database is down")

    def ping(self):
        self._check()

    def insert_match(self, match_id, home, away, start_time):
        self._check()
        if match_id in self.matches:
            return False
        self.matches[match_id] = {
            "match_id": match_id, "home_team": home, "away_team": away, "start_time": start_time,
            "score": "0-0", "minute": 0, "status": "SCHEDULED", "last_seq": 0, "status_seq": 0,
            "yellow_home": 0, "red_home": 0, "yellow_away": 0, "red_away": 0, "updated_at": now_z()}
        return True

    def get_match(self, match_id):
        self._check()
        row = self.matches.get(match_id)
        return dict(row) if row else None

    def all_matches(self):
        self._check()
        return [dict(self.matches[i]) for i in sorted(self.matches)]

    def save_snapshots(self, states):
        self._check()
        for s in states:
            self.matches[s["match_id"]].update({k: v for k, v in s.items() if k != "match_id"})

    def insert_events(self, events):
        self._check()
        for e in events:
            self.events.setdefault(e["event_id"], dict(e))

    def get_events(self, match_id, after_seq, limit):
        self._check()
        rows = sorted((e for e in self.events.values() if e["match_id"] == match_id and e["seq"] > after_seq),
                      key=lambda e: (e["seq"], e["event_id"]))[:limit]
        out = []
        for e in rows:
            view = {k: e[k] for k in ("event_id", "seq", "type", "minute", "score")}
            view.update({k: e[k] for k in ("team", "player", "reason") if e.get(k) is not None})
            view["ts"] = e["ts"]
            out.append(view)
        return out


# ---------------------------------------------------------------- the event queue
class FakeBus:
    """publish() keeps the events (as JSON, like the stream would); the test then gives them to the consumer."""

    def __init__(self):
        self.sent = []
        self.down = False

    def ping(self):
        if self.down:
            raise BusError("the queue is down")

    def publish(self, events):
        if self.down:
            raise BusError("the queue is down")
        self.sent.extend(json.loads(json.dumps(e)) for e in events)

    def take(self):
        events, self.sent = self.sent, []
        return events
