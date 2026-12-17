"""Settings (from environment variables, with defaults that match docker-compose).   (Owner: Member 1)

Lab 8 rule: one URL per service, read from an environment variable.
Inside Docker the host is the SERVICE NAME (redis, postgres), on your laptop it is localhost.
"""
import os

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://live:live@localhost:5432/livescore")

# The event queue is a Redis STREAM with a consumer group (Lab 7: "Streams and consumer groups").
STREAM = "match_updates"                       # the queue the API writes to
CONSUMER_GROUP = "score-consumer"
CONSUMER_NAME = os.environ.get("CONSUMER_NAME", "consumer-1")   # a restart with the same name re-reads its unacked events
STREAM_MAXLEN = 1_000_000                      # the stream keeps about this many events

FINISHED_TTL = 24 * 3600          # Redis keys of a finished match live 24 h more (Lab 7: TTL)
SNAPSHOT_EVERY = 1.0              # the consumer writes match state to PostgreSQL about once per second
