"""The three outside services, kept in one place.   (Owner: Member 1)

    services.redis  -> Redis client          (hot state, idempotency, timeline, counters)
    services.db     -> PgStore               (PostgreSQL: matches + match_events)
    services.bus    -> KafkaBus              (producer for the topic match_updates)

The tests put fake objects here, so the whole logic can run without the real services.
"""
redis = None
db = None
bus = None


def connect_all(with_bus=True):
    global redis, db, bus
    from . import bus as bus_module
    from . import cache, config, pg

    try:
        redis = cache.connect(config.REDIS_URL)
        redis.ping()
    except Exception as e:
        raise RuntimeError(f"cannot reach Redis at {config.REDIS_URL}. Did you run 'docker compose up -d'? ({e})")

    try:
        db = pg.PgStore(config.DATABASE_URL)
        db.init_schema()
    except Exception as e:
        raise RuntimeError(f"cannot reach PostgreSQL at {config.DATABASE_URL}. Did you run 'docker compose up -d'? ({e})")

    if with_bus:
        bus = bus_module.KafkaBus(config.KAFKA_BOOTSTRAP, config.KAFKA_TOPIC, config.KAFKA_PARTITIONS)
        try:
            bus.ensure_topic()
        except Exception as e:  # the API still starts; GET /health will answer 503 until Kafka is back
            print(f"WARNING: Kafka is not ready ({e})")
