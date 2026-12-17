# Live Score API - Reference (v1)

This is the **fixed contract** for the service. Any implementation (Python, Node, Go, Java...) must expose
exactly these routes, request bodies and responses so that `scripts/simulator.py` and `scripts/watch.py`
work against it unchanged. `scripts/mock_server.py` is an executable reference of every rule below.

- **Base URL:** `http://<host>:<port>/api/v1`
- **Format:** JSON (`Content-Type: application/json`), UTF-8
- **Times:** ISO 8601, UTC. A missing timezone suffix is treated as UTC (`2025-02-01T20:00:00` = `2025-02-01T20:00:00Z`)

## Route table

| # | Method | Path | Purpose | Success |
|---|--------|------|---------|---------|
| 1 | `POST` | `/matches` | Create a match | `201` |
| 2 | `GET`  | `/matches` | List matches (filter by status, paginated) | `200` |
| 3 | `GET`  | `/matches/{match_id}` | Full match view (score, status, cards) | `200` |
| 4 | `GET`  | `/matches/{match_id}/score` | Live score (hot path, served from Redis) | `200` |
| 5 | `GET`  | `/matches/{match_id}/events` | Timeline: goals, cards, period changes | `200` |
| 6 | `POST` | `/events` | Ingest **one** event -> Kafka `match_updates` | `202` |
| 7 | `POST` | `/events/batch` | Ingest **many** events in one request -> Kafka | `202` |
| 8 | `GET`  | `/health` | Liveness / dependency check | `200` |
| 9 | `GET`  | `/stats` | Ingest counters (used while load testing) | `200` |

Routes 1, 4 and 6 are the three from the original spec (create match, get live score, push an update).
Routes 2, 3, 5, 7, 8, 9 are additions needed to watch many matches, see cards, and load test.

---

## Common types

### Match status
`SCHEDULED` -> `LIVE` -> `HALF_TIME` -> `LIVE` -> `FINISHED`

"Live" in the `?status=live` filter means `LIVE` or `HALF_TIME`.

### ScoreView (route 4)
```json
{
  "match_id": 1001,
  "home_team": "Barcelona",
  "away_team": "Real Madrid",
  "score": "2-1",
  "minute": 78,
  "status": "LIVE"
}
```
`score` is always `"<home>-<away>"`. `minute` is an integer (0-150).

### MatchView (routes 2, 3)
ScoreView plus:
```json
{
  "start_time": "2025-02-01T20:00:00",
  "cards": {
    "home": { "yellow": 2, "red": 0 },
    "away": { "yellow": 1, "red": 1 }
  },
  "updated_at": "2025-02-01T20:48:31Z"
}
```
A second yellow counts as one more yellow **and** one red.

### Event (routes 5, 6, 7 and the Kafka message)

| Field | Type | Required | Notes |
|-------|------|----------|-------|
| `match_id` | int | yes | Must exist (see `POST /matches`) |
| `type` | string | yes* | One of the types below. *Defaults to `SCORE_UPDATE` if omitted (legacy messages) |
| `score` | string | yes | Score **after** this event, `"3-1"` |
| `minute` | int | yes | 0-150 |
| `seq` | int | yes* | Per-match counter, starts at 1, strictly increasing, set by the producer. *If omitted the server uses arrival order |
| `event_id` | string | recommended | Unique per event; used for de-duplication (e.g. `"<run>-<match_id>-<seq>"`) |
| `team` | `"home"` / `"away"` | for `GOAL`, `YELLOW_CARD`, `RED_CARD` | Team of the player |
| `player` | string | for `GOAL`, cards | e.g. `"J. Silva"` |
| `reason` | string | optional | Red cards: `STRAIGHT_RED` or `SECOND_YELLOW` |
| `ts` | ISO 8601 | optional | Event time; the server fills it if missing |

**Event types**

| Type | Effect |
|------|--------|
| `KICKOFF` | status -> `LIVE` |
| `GOAL` | score/minute updated; added to timeline |
| `YELLOW_CARD` | `cards.<team>.yellow += 1`; added to timeline |
| `RED_CARD` | `cards.<team>.red += 1`; added to timeline |
| `HALF_TIME` | status -> `HALF_TIME` |
| `SECOND_HALF` | status -> `LIVE` |
| `FULL_TIME` | status -> `FINISHED` |
| `SCORE_UPDATE` | state snapshot only: updates score + minute, **not** stored in the timeline |

Everything except `SCORE_UPDATE` is stored in the timeline (route 5).

**Processing rules (the consumer must follow these)**

1. **Ordering by `seq`, per field group.** `score`+`minute` are replaced only if the event's `seq` is higher than
   the last applied one. `status` follows the same rule using its own last-seq. Late events therefore never
   move a match backwards.
2. **Timeline events are idempotent.** A repeated `event_id` is ignored - card counters are never incremented twice.
3. **Cards are counted from timeline events**, not from `seq`, so a card that arrives late is still counted.
4. Kafka partition key is `match_id`, so events of one match are consumed in order unless several HTTP
   requests carrying the same match race each other - rules 1-3 make that safe.

### Error format
Every non-2xx response:
```json
{ "status": "error", "code": "MATCH_NOT_FOUND", "message": "match not found" }
```

| HTTP | `code` | When |
|------|--------|------|
| 400 | `VALIDATION_ERROR` / `INVALID_JSON` / `INVALID_BODY` | Malformed request |
| 404 | `MATCH_NOT_FOUND` | Unknown `match_id` |
| 409 | `MATCH_ALREADY_EXISTS` | `POST /matches` with an existing id |
| 413 | `BATCH_TOO_LARGE` | More than 5000 events in a batch |
| 422 | `INVALID_EVENT` / `INVALID_SCORE` / `INVALID_MINUTE` / `INVALID_TEAM` / `INVALID_SEQ` | Event fails validation |
| 503 | `UNAVAILABLE` | Kafka / Redis / DB unreachable |

---

## 1. Create match

`POST /api/v1/matches`

```json
{
  "match_id": 1001,
  "home_team": "Barcelona",
  "away_team": "Real Madrid",
  "start_time": "2025-02-01T20:00:00"
}
```
**201 Created**
```json
{ "status": "created", "match_id": 1001 }
```
Initial state: `score "0-0"`, `minute 0`, `status SCHEDULED`. Errors: `400`, `409`.

```bash
curl -X POST http://localhost:8000/api/v1/matches -H 'Content-Type: application/json' \
  -d '{"match_id":1001,"home_team":"Barcelona","away_team":"Real Madrid","start_time":"2025-02-01T20:00:00"}'
```

## 2. List matches

`GET /api/v1/matches?status=live&limit=50&offset=0`

| Query | Default | Values |
|-------|---------|--------|
| `status` | `all` | `all`, `live`, `scheduled`, `finished` |
| `limit` | 50 | 1-500 |
| `offset` | 0 | >= 0 |

**200**
```json
{
  "total": 2, "limit": 50, "offset": 0,
  "matches": [ { "...MatchView": "sorted by match_id" } ]
}
```

## 3. Get match

`GET /api/v1/matches/{match_id}` -> **200** MatchView, or **404**.

## 4. Get live score

`GET /api/v1/matches/{match_id}/score` -> **200** ScoreView, or **404**.

Served from Redis; falls back to the database if the key is missing (and repopulates Redis).

```bash
curl http://localhost:8000/api/v1/matches/1001/score
# {"match_id":1001,"home_team":"Barcelona","away_team":"Real Madrid","score":"2-1","minute":78,"status":"LIVE"}
```

## 5. Match timeline

`GET /api/v1/matches/{match_id}/events?after_seq=0&limit=100`

Returns timeline events ordered by `seq`. Use `after_seq` as a cursor to poll for new events only.

**200**
```json
{
  "match_id": 1001,
  "events": [
    { "event_id": "a1-1001-1",  "seq": 1,  "type": "KICKOFF", "minute": 0, "score": "0-0", "ts": "2025-02-01T20:00:00Z" },
    { "event_id": "a1-1001-14", "seq": 14, "type": "GOAL", "minute": 12, "score": "1-0",
      "team": "home", "player": "R. Silva", "ts": "2025-02-01T20:12:05Z" },
    { "event_id": "a1-1001-31", "seq": 31, "type": "RED_CARD", "minute": 37, "score": "1-0",
      "team": "away", "player": "K. Torres", "reason": "STRAIGHT_RED", "ts": "2025-02-01T20:37:40Z" }
  ]
}
```

## 6. Ingest one event

`POST /api/v1/events` - body is one Event.

```json
{
  "event_id": "a1-1001-52", "match_id": 1001, "seq": 52, "type": "GOAL",
  "minute": 78, "team": "home", "player": "R. Silva", "score": "3-1"
}
```
**202 Accepted** `{ "status": "accepted" }`

202 means "validated and published to Kafka", **not** "already visible in the DB". Visibility is normally
within milliseconds. Errors: `400`, `404`, `422`, `503`.

Legacy minimal body (equivalent to `SCORE_UPDATE`):
```json
{ "match_id": 1001, "score": "3-1", "minute": 86 }
```

## 7. Ingest many events

`POST /api/v1/events/batch` - up to 5000 events per request. This is the route that makes 100k events/s possible
(200 requests/s x 500 events).

```json
{ "events": [ { "...Event": "" }, { "...Event": "" } ] }
```
**202 Accepted**
```json
{ "status": "accepted", "accepted": 498, "rejected": 2,
  "errors": [ { "index": 17, "code": "MATCH_NOT_FOUND" }, { "index": 301, "code": "INVALID_SCORE" } ] }
```
Valid events are published even when others in the same batch are rejected. `errors` lists at most the first 10.

## 8. Health

`GET /api/v1/health` -> `200 { "status": "ok", "time": "..." }`.
A real implementation should return `503` if Kafka, Redis or the DB is unreachable.

## 9. Stats

`GET /api/v1/stats` -> `200`
```json
{ "events_received": 673165, "events_applied": 660000, "events_duplicate": 0, "events_stale": 13165,
  "events_rejected": 0, "events_per_sec": 99874, "requests": 1574, "matches": 8, "uptime_sec": 13.3 }
```
Compare `events_received` with what the simulator reports as accepted to detect lost events.

---

## Kafka contract

| Item | Value |
|------|-------|
| Topic | `match_updates` |
| Key | `match_id` (as string) - keeps one match in one partition |
| Value | Event JSON exactly as defined above |
| Partitions | 12 recommended (1 consumer instance per partition at most) |
| Producer | `acks=1`, `linger.ms=5`, `compression.type=lz4`, batching on |
| Consumer group | `score-consumer` |

## Redis keys

| Key | Type | Content | TTL |
|-----|------|---------|-----|
| `match:{id}` | hash | `home_team, away_team, start_time, score, minute, status, last_seq, status_seq, yh, rh, ya, ra, updated_at` | 24 h after `FINISHED` |
| `match:{id}:events` | list / zset | timeline events (JSON) ordered by `seq` | same |
| `match:{id}:seen` | set | `event_id`s of timeline events (idempotency) | same |
| `matches:ids` | set | all known match ids (cheap existence check in the API) | none |
| `matches:live` | set | ids with status `LIVE` / `HALF_TIME` | none |

Apply an event in one atomic step (Lua script or `MULTI`) so the `seq` comparison and the write cannot race.

## Database schema (PostgreSQL)

```sql
CREATE TABLE matches (
  match_id    BIGINT PRIMARY KEY,
  home_team   VARCHAR(80) NOT NULL,
  away_team   VARCHAR(80) NOT NULL,
  start_time  DATETIME    NOT NULL,
  score       VARCHAR(9)  NOT NULL DEFAULT '0-0',
  minute      SMALLINT    NOT NULL DEFAULT 0,
  status      ENUM('SCHEDULED','LIVE','HALF_TIME','FINISHED') NOT NULL DEFAULT 'SCHEDULED',
  last_seq    BIGINT      NOT NULL DEFAULT 0,
  yellow_home SMALLINT NOT NULL DEFAULT 0, red_home SMALLINT NOT NULL DEFAULT 0,
  yellow_away SMALLINT NOT NULL DEFAULT 0, red_away SMALLINT NOT NULL DEFAULT 0,
  updated_at  TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  KEY idx_status (status)
);

CREATE TABLE match_events (
  event_id  VARCHAR(64) PRIMARY KEY,           -- idempotency
  match_id  BIGINT      NOT NULL,
  seq       BIGINT      NOT NULL,
  type      VARCHAR(16) NOT NULL,
  minute    SMALLINT    NOT NULL,
  team      ENUM('home','away') NULL,
  player    VARCHAR(80) NULL,
  reason    VARCHAR(24) NULL,
  score     VARCHAR(9)  NOT NULL,
  ts        DATETIME    NOT NULL,
  KEY idx_match_seq (match_id, seq),
  CONSTRAINT fk_match FOREIGN KEY (match_id) REFERENCES matches(match_id)
);
```
`SCORE_UPDATE` snapshots are **not** inserted into `match_events`. Snapshots are coalesced: the consumer keeps
the latest state per match in memory and writes it to `matches` about once per second.
(MongoDB alternative: one `matches` collection with an embedded `events` array, unique index on `events.event_id`.)
