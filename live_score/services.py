"""The outside services, kept in one place.   (Owner: Member 1)

    services.redis  -> Redis client          (hot state, idempotency, timeline, counters, the event stream)
    services.db     -> PgStore               (PostgreSQL: matches + match_events)
    services.bus    -> StreamBus             (the Redis Stream `match_updates`)

The tests put fake objects here, so the whole logic can run without the real services.
"""
redis = None
db = None
bus = None


def connect_all():
    global redis, db, bus
    from . import bus as bus_module
    from . import cache, config, pg

    try:
        redis = cache.connect(config.REDIS_URL)
        redis.ping()
    except Exception as e:
        raise RuntimeError(f"cannot reach Redis at {config.REDIS_URL}. Is Redis running? ({e})")

    try:
        db = pg.PgStore(config.DATABASE_URL)
        db.init_schema()
    except Exception as e:
        raise RuntimeError(f"cannot reach PostgreSQL at {config.DATABASE_URL}. Is PostgreSQL running? ({e})")

    bus = bus_module.StreamBus(redis, config.STREAM, config.CONSUMER_GROUP, config.STREAM_MAXLEN)
    bus.ensure_group()
