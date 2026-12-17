"""The consumer: reads the Redis Stream `match_updates` and applies the events.   (Owner: Member 4)

Run it as its own process:   python -m live_score.consumer
It is a member of the consumer group `score-consumer` (Lab 7: Streams and consumer groups):
XREADGROUP gives it new messages, XACK tells Redis the batch is done. A message that was read but not
acknowledged (the consumer crashed) is read again on the next start, and rules 1-3 make a re-delivery safe.

For every event (all in ONE atomic Redis step, WATCH/MULTI):
  1. score+minute are replaced only if the event's seq is HIGHER than last_seq.
     status follows the same rule with its own counter (status_seq). A late event never moves a match backwards.
  2. Timeline events are idempotent: the same event_id is stored once, cards are never counted twice.
  3. Cards are counted from timeline events, not from seq, so a card that arrives late is still counted.
Timeline events are also stored in PostgreSQL (first, so a crash never loses them);
the latest state of every changed match is written to PostgreSQL about once per second (snapshots are coalesced).
"""
import json
import time

from . import cache, config
from . import services as svc
from .ingest import BadEvent, validate
from .utils import STATUS_OF, now_z

dirty = set()            # matches that changed since the last snapshot write


def timeline_view(e):
    """The event as route 5 shows it."""
    view = {"event_id": e["event_id"], "seq": e["seq"], "type": e["type"], "minute": e["minute"],
            "score": e["score"]}
    for key in ("team", "player", "reason"):
        if e.get(key) is not None:
            view[key] = e[key]
    view["ts"] = e["ts"]
    return view


def apply_event(e):
    """Apply one event in one atomic step. Returns 'applied', 'duplicate', 'stale' or 'missing'."""
    r = svc.redis
    match_id = e["match_id"]
    key, seen, timeline = cache.match_key(match_id), cache.seen_key(match_id), cache.events_key(match_id)
    is_timeline = e["type"] != "SCORE_UPDATE"            # snapshots are not stored in the timeline

    if not r.exists(key) and cache.read_hash(match_id) is None:
        return "missing"

    with r.pipeline() as pipe:
        while True:
            try:
                pipe.watch(key, seen)                    # if somebody changes these keys, we try again
                h = pipe.hgetall(key)
                if not h:
                    pipe.unwatch()
                    return "missing"
                if is_timeline and pipe.sismember(seen, e["event_id"]):
                    pipe.unwatch()
                    return "duplicate"                   # rule 2

                new = {}
                if is_timeline and e["type"] in ("YELLOW_CARD", "RED_CARD"):   # rule 3
                    side = "h" if e["team"] == "home" else "a"
                    if e["type"] == "YELLOW_CARD":
                        new["y" + side] = int(h["y" + side]) + 1
                    else:
                        new["r" + side] = int(h["r" + side]) + 1
                        if e["reason"] == "SECOND_YELLOW":
                            new["y" + side] = int(h["y" + side]) + 1   # one more yellow AND one red

                if e["seq"] > int(h["last_seq"]):                      # rule 1: score + minute
                    new.update(score=e["score"], minute=e["minute"], last_seq=e["seq"])
                status = STATUS_OF.get(e["type"])
                if status and e["seq"] > int(h["status_seq"]):         # rule 1: status
                    new.update(status=status, status_seq=e["seq"])

                if not is_timeline and not new:
                    pipe.unwatch()
                    return "stale"                       # an older snapshot: nothing to do

                pipe.multi()
                if is_timeline:
                    pipe.sadd(seen, e["event_id"])
                    pipe.zadd(timeline, {json.dumps(timeline_view(e)): e["seq"]})
                if new:
                    new["updated_at"] = now_z()
                    pipe.hset(key, mapping=new)
                if "status" in new:
                    if new["status"] in cache.LIVE_STATUSES:
                        pipe.sadd(cache.LIVE_KEY, match_id)
                    else:
                        pipe.srem(cache.LIVE_KEY, match_id)
                    if new["status"] == "FINISHED":          # finished matches leave Redis after 24 h
                        for k in (key, seen, timeline):
                            pipe.expire(k, config.FINISHED_TTL)
                pipe.execute()
                return "applied"
            except cache.WatchError:
                continue


def clean(e):
    """The checked event, or None. A bad message (not sent by our API) must be skipped,
    or the consumer would retry it forever."""
    try:
        event = validate(e)
    except BadEvent:
        return None
    if event["seq"] is None or (event["type"] != "SCORE_UPDATE" and e.get("event_id") is None):
        return None
    return event


def process_batch(events):
    """Apply a list of events (what one read of the stream returned)."""
    # events of unknown matches cannot be stored (the API checks, but Redis may have been flushed meanwhile)
    good = [c for c in map(clean, events) if c is not None]
    known = {}
    for e in good:
        if e["match_id"] not in known:          # read_hash also refills Redis BEFORE the new events are stored
            known[e["match_id"]] = cache.read_hash(e["match_id"]) is not None
    usable = [e for e in good if known[e["match_id"]]]

    # timeline events go to PostgreSQL FIRST: a repeated event_id is ignored there, so a re-delivery is safe
    timeline = {e["event_id"]: e for e in usable if e["type"] != "SCORE_UPDATE"}
    if timeline:
        svc.db.insert_events(list(timeline.values()))

    counts = {"applied": 0, "duplicate": 0, "stale": 0}
    changed = []
    for e in usable:
        result = apply_event(e)
        dirty.add(e["match_id"])                # marked at once: a crash in the middle must not lose it
        if result in counts:
            counts[result] += 1
        if result == "applied" and e["match_id"] not in changed:
            changed.append(e["match_id"])

    cache.bump(events_applied=counts["applied"], events_duplicate=counts["duplicate"],
               events_stale=counts["stale"], events_rejected=len(events) - len(usable))
    if changed:                                          # tell the live stream (bonus)
        pipe = svc.redis.pipeline()
        for match_id in changed:
            pipe.publish(cache.CHANNEL, match_id)
        pipe.execute()
    return counts


def flush_snapshots():
    """Write the latest state of every changed match to PostgreSQL (called about once per second)."""
    ids = list(dirty)
    states = []
    for match_id in ids:
        h = svc.redis.hgetall(cache.match_key(match_id))
        if h:
            states.append({"match_id": match_id, "score": h["score"], "minute": int(h["minute"]),
                           "status": h["status"], "last_seq": int(h["last_seq"]),
                           "status_seq": int(h["status_seq"]), "yellow_home": int(h["yh"]),
                           "red_home": int(h["rh"]), "yellow_away": int(h["ya"]), "red_away": int(h["ra"]),
                           "updated_at": h["updated_at"]})
    if states:
        svc.db.save_snapshots(states)
    dirty.difference_update(ids)


# ---------------------------------------------------------------- the stream loop
def decode(entries):
    """[(entry_id, {"data": json})] -> (list of event dicts, number of broken messages)."""
    events, broken = [], 0
    for _entry_id, fields in entries:
        try:
            events.append(json.loads(fields["data"]))
        except (ValueError, KeyError, TypeError):
            broken += 1                       # a message our API did not write: skip it (it is acknowledged below)
    return events, broken


def consume_once(name, pending=False, block_ms=200, count=500):
    """Read ONE batch from the stream, apply it, acknowledge it. Returns how many messages were read.
    pending=True reads the messages this consumer got before but never acknowledged (after a crash)."""
    r = svc.redis
    if pending:
        response = r.xreadgroup(config.CONSUMER_GROUP, name, {config.STREAM: "0"}, count=count)
    else:
        response = r.xreadgroup(config.CONSUMER_GROUP, name, {config.STREAM: ">"}, count=count, block=block_ms)
    entries = [entry for _stream, items in (response or []) for entry in items]
    if not entries:
        return 0
    events, broken = decode(entries)
    if broken:
        cache.bump(events_rejected=broken)
    if events:
        process_batch(events)
    r.xack(config.STREAM, config.CONSUMER_GROUP, *[entry_id for entry_id, _ in entries])   # only AFTER applying
    return len(entries)


def run():
    name = config.CONSUMER_NAME
    pending = True                       # first, finish what a previous run left unacknowledged
    last_flush = time.time()
    print(f"consumer {name} started (group {config.CONSUMER_GROUP}, stream {config.STREAM}). Ctrl+C to stop.")
    try:
        while True:
            try:
                read = consume_once(name, pending)
                if pending and read == 0:
                    pending = False
                if time.time() - last_flush >= config.SNAPSHOT_EVERY:
                    flush_snapshots()
                    last_flush = time.time()
            except KeyboardInterrupt:
                raise
            except Exception as e:       # Redis or PostgreSQL down: wait, then read the unacknowledged ones again
                print("problem, retrying in 2 s:", e)
                time.sleep(2)
                pending = True
    except KeyboardInterrupt:
        pass
    finally:
        flush_snapshots()


def main():
    svc.connect_all()
    cache.warm()
    # a crash may have happened before the last snapshot: write every match once
    dirty.update(int(i) for i in svc.redis.smembers(cache.IDS_KEY))
    run()


if __name__ == "__main__":
    main()
