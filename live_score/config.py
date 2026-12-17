"""Settings (from environment variables, with defaults for docker-compose).   (Owner: Member 1)"""
import os

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = "match_updates"
KAFKA_PARTITIONS = 12
CONSUMER_GROUP = "score-consumer"

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://live:live@localhost:5432/livescore")

FINISHED_TTL = 24 * 3600          # Redis keys of a finished match live 24 h more
SNAPSHOT_EVERY = 1.0              # the consumer writes match state to PostgreSQL about once per second
