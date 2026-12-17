"""Redis: the hot copy of every match + counters.   (Owner: Member 1)

Keys (from the reference):
  match:{id}          hash   home_team, away_team, start_time, score, minute, status, last_seq, status_seq,
                             yh, rh, ya, ra, updated_at
  match:{id}:events   zset   timeline events (JSON) with score = seq
  match:{id}:seen     set    event_ids of timeline events (idempotency)
  matches:ids         set    all match ids
  matches:live        set    ids with status LIVE / HALF_TIME
Extra keys we use:  stats (hash of counters), stats:rx:{second} (events per second), match:{id}:arrival (seq counter)
and the pub/sub channel `match_changes` (the live stream).
"""
import json
import time

from . import config
from . import services as svc
from .utils import STATUS_OF

try:
    from redis.exceptions import RedisError, WatchError
except ImportError:  # the tests run without the package (they use a fake Redis)
    class RedisError(Exception):
        pass

    class WatchError(RedisError):
        pass

IDS_KEY = "matches:ids"
LIVE_KEY = "matches:live"
STATS_KEY = "stats"
CHANNEL = "match_changes"
LIVE_STATUSES = ("LIVE", "HALF_TIME")


def connect(url):
    import redis

    return redis.Redis.from_url(url, decode_responses=True)


def match_key(match_id):
    return f"match:{match_id}"


def events_key(match_id):
    return f"match:{match_id}:events"


def seen_key(match_id):
    return f"match:{match_id}:seen"


# ---------------------------------------------------------------- match hash <-> views
def hash_from_row(row):
    """A PostgreSQL row (dict) -> the fields of the Redis hash."""
    return {
        "home_team": row["home_team"], "away_team": row["away_team"], "start_time": row["start_time"],
        "score": row["score"], "minute": row["minute"], "status": row["status"],
        "last_seq": row["last_seq"], "status_seq": row["status_seq"],
        "yh": row["yellow_home"], "rh": row["red_home"], "ya": row["yellow_away"], "ra": row["red_away"],
        "updated_at": row["updated_at"],
    }


def score_view(match_id, h):
    """ScoreView (route 4)."""
    return {"match_id": match_id, "home_team": h["home_team"], "away_team": h["away_team"],
            "score": h["score"], "minute": int(h["minute"]), "status": h["status"]}


def match_view(match_id, h):
    """MatchView (routes 2 and 3)."""
    view = score_view(match_id, h)
    view["start_time"] = h["start_time"]
    view["cards"] = {"home": {"yellow": int(h["yh"]), "red": int(h["rh"])},
                     "away": {"yellow": int(h["ya"]), "red": int(h["ra"])}}
    view["updated_at"] = h["updated_at"]
    return view


# ---------------------------------------------------------------- reading + refilling
def rebuild(row, events):
    """The PostgreSQL snapshot can be ~1 second old, but match_events is written first.
    So the cards, and any newer score / status, are taken from the stored events."""
    h = hash_from_row(row)
    h.update(yh=0, rh=0, ya=0, ra=0)
    for e in events:                                     # events are ordered by seq
        side = "h" if e.get("team") == "home" else "a"
        if e["type"] == "YELLOW_CARD":
            h["y" + side] += 1
        elif e["type"] == "RED_CARD":
            h["r" + side] += 1
            if e.get("reason") == "SECOND_YELLOW":
                h["y" + side] += 1
        if e["seq"] > h["last_seq"]:
            h.update(score=e["score"], minute=e["minute"], last_seq=e["seq"])
        if e["type"] in STATUS_OF and e["seq"] > h["status_seq"]:
            h.update(status=STATUS_OF[e["type"]], status_seq=e["seq"])
    return h


def store_row(row):
    """Put one match (hash, timeline, seen ids) back in Redis. Never overwrites a live hash. Returns the hash."""
    match_id = row["match_id"]
    key = match_key(match_id)
    events = svc.db.get_events(match_id, 0, 100000)
    h = rebuild(row, events)
    with svc.redis.pipeline() as pipe:
        while True:
            try:
                pipe.watch(key)
                current = pipe.hgetall(key)
                if current:                              # somebody else filled it first
                    pipe.unwatch()
                    return current
                pipe.multi()
                pipe.hset(key, mapping=h)
                pipe.sadd(IDS_KEY, match_id)
                for e in events:
                    pipe.sadd(seen_key(match_id), e["event_id"])
                    pipe.zadd(events_key(match_id), {json.dumps(e): e["seq"]})
                if h["status"] in LIVE_STATUSES:
                    pipe.sadd(LIVE_KEY, match_id)
                else:
                    pipe.srem(LIVE_KEY, match_id)
                if h["status"] == "FINISHED":
                    for k in (key, events_key(match_id), seen_key(match_id)):
                        pipe.expire(k, config.FINISHED_TTL)
                pipe.execute()
                return {k: str(v) for k, v in h.items()}
            except WatchError:
                continue


def read_hash(match_id):
    """The match hash from Redis; if the key is missing, read PostgreSQL and fill Redis again."""
    h = svc.redis.hgetall(match_key(match_id))
    if h:
        return h
    row = svc.db.get_match(match_id)
    return store_row(row) if row else None


def is_known(match_id):
    """Does this match exist? (cheap set lookup, PostgreSQL only when Redis does not know it)"""
    if svc.redis.sismember(IDS_KEY, match_id):
        return True
    return read_hash(match_id) is not None


def warm():
    """After a Redis restart: copy every match from PostgreSQL back into Redis."""
    for row in svc.db.all_matches():
        if not svc.redis.exists(match_key(row["match_id"])):
            store_row(row)
        else:
            svc.redis.sadd(IDS_KEY, row["match_id"])


# ---------------------------------------------------------------- counters (GET /stats)
def bump(**counts):
    """cache.bump(events_applied=3, events_stale=1)"""
    pipe = svc.redis.pipeline()
    for name, n in counts.items():
        if n:
            pipe.hincrby(STATS_KEY, name, n)
    pipe.execute()


def bump_received(n):
    """Count accepted events + remember them per second (for events_per_sec)."""
    if not n:
        return
    second = int(time.time())
    pipe = svc.redis.pipeline()
    pipe.hincrby(STATS_KEY, "events_received", n)
    pipe.incrby(f"stats:rx:{second}", n)
    pipe.expire(f"stats:rx:{second}", 30)
    pipe.execute()


def events_per_sec(window=5):
    now = int(time.time())
    values = svc.redis.mget([f"stats:rx:{now - i}" for i in range(window)])
    return round(sum(int(v) for v in values if v) / window, 1)
