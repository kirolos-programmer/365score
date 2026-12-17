"""PostgreSQL: the tables `matches` and `match_events`.   (Owner: Member 1)

All SQL of the project is in this file. The rest of the code calls the methods of PgStore.
"""
from contextlib import contextmanager

from .utils import fmt_start, fmt_z, parse_time

try:
    import psycopg2
    import psycopg2.extras
    import psycopg2.pool
    DbError = psycopg2.Error
except ImportError:  # the tests run without the driver (they use a fake store)
    psycopg2 = None

    class DbError(Exception):
        pass


SCHEMA = """
CREATE TABLE IF NOT EXISTS matches (
  match_id    BIGINT PRIMARY KEY,
  home_team   VARCHAR(80) NOT NULL,
  away_team   VARCHAR(80) NOT NULL,
  start_time  TIMESTAMP   NOT NULL,
  score       VARCHAR(9)  NOT NULL DEFAULT '0-0',
  minute      SMALLINT    NOT NULL DEFAULT 0,
  status      VARCHAR(10) NOT NULL DEFAULT 'SCHEDULED'
              CHECK (status IN ('SCHEDULED','LIVE','HALF_TIME','FINISHED')),
  last_seq    BIGINT      NOT NULL DEFAULT 0,
  status_seq  BIGINT      NOT NULL DEFAULT 0,
  yellow_home SMALLINT NOT NULL DEFAULT 0, red_home SMALLINT NOT NULL DEFAULT 0,
  yellow_away SMALLINT NOT NULL DEFAULT 0, red_away SMALLINT NOT NULL DEFAULT 0,
  updated_at  TIMESTAMP   NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);
CREATE INDEX IF NOT EXISTS idx_status ON matches (status);

CREATE TABLE IF NOT EXISTS match_events (
  event_id VARCHAR(64) PRIMARY KEY,                     -- idempotency
  match_id BIGINT      NOT NULL REFERENCES matches (match_id),
  seq      BIGINT      NOT NULL,
  type     VARCHAR(16) NOT NULL,
  minute   SMALLINT    NOT NULL,
  team     VARCHAR(4)  CHECK (team IN ('home', 'away')),
  player   VARCHAR(80),
  reason   VARCHAR(24),
  score    VARCHAR(9)  NOT NULL,
  ts       TIMESTAMP   NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_match_seq ON match_events (match_id, seq);
"""

MATCH_COLUMNS = ("match_id, home_team, away_team, start_time, score, minute, status, last_seq, status_seq, "
                 "yellow_home, red_home, yellow_away, red_away, updated_at")


def match_row(r):
    """database row -> plain dict (times as text, like the API shows them)."""
    row = dict(r)
    row["start_time"] = fmt_start(row["start_time"])
    row["updated_at"] = fmt_z(row["updated_at"])
    return row


def naive_utc(text):
    """'2025-02-01T20:00:00Z' -> datetime without tzinfo (the columns are TIMESTAMP, stored as UTC)."""
    return parse_time(text).replace(tzinfo=None)


class PgStore:
    def __init__(self, url, minconn=1, maxconn=10):
        self.pool = psycopg2.pool.ThreadedConnectionPool(minconn, maxconn, url)

    @contextmanager
    def cursor(self):
        """A cursor inside a transaction: saved when the block ends well, rolled back on an error."""
        conn = self.pool.getconn()
        broken = False
        try:
            with conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    yield cur
        except psycopg2.OperationalError:
            broken = True
            raise
        finally:
            self.pool.putconn(conn, close=broken)

    def init_schema(self):
        with self.cursor() as cur:
            cur.execute(SCHEMA)

    def ping(self):
        with self.cursor() as cur:
            cur.execute("SELECT 1")

    # ---------------------------------------------------------------- matches
    def insert_match(self, match_id, home, away, start_time):
        """Returns False if a match with this id already exists."""
        with self.cursor() as cur:
            cur.execute("INSERT INTO matches (match_id, home_team, away_team, start_time) VALUES (%s,%s,%s,%s) "
                        "ON CONFLICT (match_id) DO NOTHING", (match_id, home, away, naive_utc(start_time)))
            return cur.rowcount == 1

    def get_match(self, match_id):
        with self.cursor() as cur:
            cur.execute(f"SELECT {MATCH_COLUMNS} FROM matches WHERE match_id = %s", (match_id,))
            r = cur.fetchone()
        return match_row(r) if r else None

    def all_matches(self):
        with self.cursor() as cur:
            cur.execute(f"SELECT {MATCH_COLUMNS} FROM matches ORDER BY match_id")
            return [match_row(r) for r in cur.fetchall()]

    def save_snapshots(self, states):
        """Write the latest state of many matches (the consumer does this about once per second)."""
        rows = [(s["score"], s["minute"], s["status"], s["last_seq"], s["status_seq"],
                 s["yellow_home"], s["red_home"], s["yellow_away"], s["red_away"],
                 naive_utc(s["updated_at"]), s["match_id"]) for s in states]
        with self.cursor() as cur:
            psycopg2.extras.execute_batch(            # many rows in few round trips
                cur, "UPDATE matches SET score=%s, minute=%s, status=%s, last_seq=%s, status_seq=%s, "
                     "yellow_home=%s, red_home=%s, yellow_away=%s, red_away=%s, updated_at=%s "
                     "WHERE match_id=%s", rows, page_size=500)

    # ---------------------------------------------------------------- timeline
    def insert_events(self, events):
        """Store timeline events. A repeated event_id is ignored."""
        rows = [(e["event_id"], e["match_id"], e["seq"], e["type"], e["minute"], e["team"], e["player"],
                 e["reason"], e["score"], naive_utc(e["ts"])) for e in events]
        with self.cursor() as cur:
            psycopg2.extras.execute_batch(
                cur, "INSERT INTO match_events (event_id, match_id, seq, type, minute, team, player, "
                     "reason, score, ts) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                     "ON CONFLICT (event_id) DO NOTHING", rows, page_size=500)

    def get_events(self, match_id, after_seq, limit):
        with self.cursor() as cur:
            cur.execute("SELECT event_id, seq, type, minute, score, team, player, reason, ts FROM match_events "
                        "WHERE match_id = %s AND seq > %s ORDER BY seq, event_id LIMIT %s",
                        (match_id, after_seq, limit))
            rows = cur.fetchall()
        events = []
        for r in rows:
            e = {"event_id": r["event_id"], "seq": r["seq"], "type": r["type"],
                 "minute": r["minute"], "score": r["score"]}
            for key in ("team", "player", "reason"):
                if r[key] is not None:
                    e[key] = r[key]
            e["ts"] = fmt_z(r["ts"])
            events.append(e)
        return events
